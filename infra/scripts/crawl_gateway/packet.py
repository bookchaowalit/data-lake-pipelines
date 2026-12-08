"""Legal packet and coverage permission checks (SPEC-001 v2.1 R1, R6, R10, AC1, AC2).

Template and the meaning of each check: knowledge store plans/scrape-gateway/LEGAL-PACKET-TEMPLATE.md.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from .errors import PacketInvalid, PermissionDenied

PACKET_SCHEMA_VERSION = "solo-empire.crawl-legal-packet.v1"
TIERS = frozenset({"T1", "T2", "T3"})
STATUSES = frozenset({"draft", "approved", "revoked"})
REQUIRED_CHECKS = (
    "tos_reviewed",
    "robots_allows",
    "no_access_control",
    "no_login_data",
    "pdpa_minimised",
    "pdpa_lia",
    "ropa_recorded",
    "copyright_facts_only",
    "retention_set",
    "raw_copy_declared",
    "takedown_contact",
    "commercial_use",
)
CHECK_RESULTS = frozenset({"pass", "fail", "pending", "n/a"})
# Same set as data_lake.scraping_coverage.READY_PERMISSION_STATUSES (kept in sync by a test).
READY_PERMISSION_STATUSES = frozenset({"approved", "bounded"})
# A packet must be reviewed at most six months after approval (legal packet template).
MAX_REVIEW_DAYS = 184
# Raw response copies (ADR-0017 D-3 option A, SPEC-001 v2.1 R6, R10): T1 only, fixed expiry,
# under the lane's own private prefix, and an R2 lifecycle rule before approval.
RAW_EXPIRE_DAYS = 30
RAW_PREFIX = "landing/raw/crawl/{lane}/"
_LANE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")


@dataclass(frozen=True)
class LanePacket:
    lane: str
    coverage_product: str
    tier: str
    status: str
    version: int
    review_by: date
    allowed_hosts: frozenset[str]
    min_interval_seconds: float
    max_requests_per_run: int
    cache_ttl_hours: float
    fields_allowed: tuple[str, ...]
    personal_fields_kept: tuple[str, ...]
    allow_assets: bool = False
    daily_call_quota: int = 0  # T1: calls per day allowed under the API terms (80 % margin applied by the owner)
    keep_raw: bool = False  # T1 only: keep API bodies as received under raw_prefix for RAW_EXPIRE_DAYS
    raw_prefix: str = ""
    raw_lifecycle_rule: str = ""


def _date(value: Any) -> date:
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value))
    except ValueError:
        raise PacketInvalid("packet_bad_review_by") from None


def _raw_retention(raw: dict[str, Any], lane: str, tier: str) -> tuple[bool, str, str]:
    """Validate the optional raw_retention block; return (keep_raw, prefix, lifecycle_rule)."""
    block = raw.get("raw_retention")
    if block is None:
        return False, "", ""
    if not isinstance(block, dict):
        raise PacketInvalid("packet_shape")
    keep_raw = block.get("keep_raw", False)
    if not isinstance(keep_raw, bool):
        raise PacketInvalid("raw_keep_invalid")
    if not keep_raw:
        return False, "", ""
    if tier != "T1":
        raise PacketInvalid("raw_keep_not_t1")
    prefix = block.get("prefix")
    if prefix != RAW_PREFIX.format(lane=lane):
        raise PacketInvalid("raw_prefix_invalid")
    expire = block.get("expire_days")
    if isinstance(expire, bool) or expire != RAW_EXPIRE_DAYS:
        raise PacketInvalid("raw_expire_days_invalid")
    rule = block.get("lifecycle_rule")
    if rule is not None and not isinstance(rule, str):
        raise PacketInvalid("raw_lifecycle_invalid")
    return True, prefix, (rule or "").strip()


def load_packet(
    packets_dir: Path, lane: str, *, today: date, require_approved: bool = True
) -> LanePacket:
    if not _LANE.match(lane):
        raise PacketInvalid("lane_name_invalid")
    path = packets_dir / f"{lane}.yaml"
    if not path.is_file():
        raise PacketInvalid("packet_missing")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError:
        raise PacketInvalid("packet_unreadable") from None
    if not isinstance(raw, dict) or raw.get("schema_version") != PACKET_SCHEMA_VERSION:
        raise PacketInvalid("packet_schema")
    if raw.get("lane") != lane:
        raise PacketInvalid("packet_lane_mismatch")
    tier = raw.get("tier")
    status = raw.get("status")
    if tier not in TIERS:
        raise PacketInvalid("packet_tier_invalid")
    if status not in STATUSES:
        raise PacketInvalid("packet_status_invalid")
    limits = raw.get("limits") or {}
    checks = raw.get("checks") or {}
    if not isinstance(limits, dict) or not isinstance(checks, dict):
        raise PacketInvalid("packet_shape")
    unknown = sorted(set(checks) - set(REQUIRED_CHECKS))
    if unknown:
        raise PacketInvalid(f"check_unknown:{unknown[0]}")
    fields_allowed = tuple(str(f) for f in raw.get("fields_allowed") or [])
    personal = tuple(str(f) for f in raw.get("personal_fields_kept") or [])
    if not set(personal) <= set(fields_allowed):
        raise PacketInvalid("packet_personal_not_allowed")
    for name in REQUIRED_CHECKS:
        entry = checks.get(name)
        if not isinstance(entry, dict) or entry.get("result") not in CHECK_RESULTS:
            raise PacketInvalid(f"check_missing:{name}")
    keep_raw, raw_prefix, raw_rule = _raw_retention(raw, lane, tier)
    try:
        packet = LanePacket(
            lane=lane,
            coverage_product=str(raw.get("coverage_product") or ""),
            tier=tier,
            status=status,
            version=int(raw.get("version") or 0),
            review_by=_date(raw.get("review_by")),
            allowed_hosts=frozenset(
                str(h).lower() for h in raw.get("allowed_hosts") or []
            ),
            min_interval_seconds=float(limits.get("min_interval_seconds", 5)),
            max_requests_per_run=int(limits.get("max_requests_per_run", 100)),
            cache_ttl_hours=float(limits.get("cache_ttl_hours", 20)),
            fields_allowed=fields_allowed,
            personal_fields_kept=personal,
            allow_assets=raw.get("allow_assets", False) is True,
            daily_call_quota=int(limits.get("daily_call_quota", 0)),
            keep_raw=keep_raw,
            raw_prefix=raw_prefix,
            raw_lifecycle_rule=raw_rule,
        )
    except (TypeError, ValueError):
        raise PacketInvalid("packet_limits_invalid") from None
    numbers = (packet.min_interval_seconds, packet.cache_ttl_hours)
    if not all(math.isfinite(n) and n >= 0 for n in numbers) or packet.max_requests_per_run < 0 or packet.daily_call_quota < 0:
        raise PacketInvalid("packet_limits_invalid")
    if not require_approved:
        return packet
    if status != "approved":
        raise PacketInvalid(f"packet_{status}")
    if packet.review_by < today:
        raise PacketInvalid("packet_expired")
    failing = [name for name in checks if checks[name].get("result") != "pass"]
    if failing:
        raise PacketInvalid(f"check_not_pass:{failing[0]}")
    approval = raw.get("approval") or {}
    if not approval.get("approved_by") or not approval.get("approved_at"):
        raise PacketInvalid("packet_unsigned")
    try:
        approved_at = _date(approval.get("approved_at"))
    except PacketInvalid:
        raise PacketInvalid("packet_bad_approved_at") from None
    if approved_at > today:
        raise PacketInvalid("packet_approved_in_future")
    if (packet.review_by - approved_at).days > MAX_REVIEW_DAYS:
        raise PacketInvalid("packet_review_too_far")
    if not packet.allowed_hosts:
        raise PacketInvalid("packet_no_hosts")
    if packet.version < 1 or packet.max_requests_per_run < 1:
        raise PacketInvalid("packet_limits_invalid")
    if packet.keep_raw and not packet.raw_lifecycle_rule:
        raise PacketInvalid("raw_lifecycle_missing")
    return packet


def require_permission(coverage_path: Path, product_id: str) -> None:
    """Raise PermissionDenied unless the coverage product is approved or bounded."""
    try:
        raw = yaml.safe_load(coverage_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        raise PermissionDenied("coverage_unreadable") from None
    products = raw.get("products") if isinstance(raw, dict) else None
    for product in products or []:
        if isinstance(product, dict) and product.get("id") == product_id:
            status = (product.get("permission") or {}).get("status")
            if status in READY_PERMISSION_STATUSES:
                return
            raise PermissionDenied(f"coverage_{status or 'missing'}")
    raise PermissionDenied("coverage_product_unknown")
