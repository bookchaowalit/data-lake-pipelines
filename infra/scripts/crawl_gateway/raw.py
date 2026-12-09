"""Raw response copies for T1 lanes (SPEC-001 v2.1 R6, R10, R12; ADR-0017 D-3 option A).

A T1 lane whose packet sets `raw_retention.keep_raw: true` may keep each API body exactly as
received, before the field filter, so a parser fix can re-parse it without calling the API again:

    landing/raw/crawl/<lane>/dt=YYYY-MM-DD/<run-id>/<request-hash>.json.gz

Rules this module enforces:

- Before the first write of a run, the bucket's lifecycle configuration must hold an enabled
  rule whose ID is the packet's `raw_retention.lifecycle_rule`, scoped by prefix inside
  `landing/raw/` and covering the lane prefix, that expires objects within 30 days. Otherwise
  nothing is written and the API call is refused (`raw_lifecycle_unverified`).
- Objects are write-once (`ObjectStore.put_bytes`), gzip with a fixed mtime.
- Each run writes one manifest, `control/manifests/source=crawl-raw/lane=<lane>/run_id=<run>.json`,
  with every raw key, its sha256 and the request hash. It holds no body, URL or credential.
- `erase_lane` deletes every raw object of a lane at once (takedown or erasure, R12).

The bucket must be private; that is a Cloudflare setting this code cannot check.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from data_lake.storage import ObjectStore, StorageConflict, StorageError

from .errors import AccessRefused
from .packet import _LANE, RAW_EXPIRE_DAYS, LanePacket

RAW_ROOT = "landing/raw/"
MANIFEST_SOURCE = "crawl-raw"
LifecycleReader = Callable[[], list[dict[str, Any]]]


def bucket_lifecycle_rules(store: ObjectStore) -> list[dict[str, Any]]:
    """Read the bucket lifecycle rules of an s3:// (R2) store. A file:// store has none."""
    if store.scheme != "s3" or not store.bucket:
        return []
    result = store._run_aws([  # noqa: SLF001 - same provider call path as every other lake write
        "s3api", "get-bucket-lifecycle-configuration", "--bucket", store.bucket,
        "--output", "json", *store._aws_args(),  # noqa: SLF001
    ])
    if result.returncode != 0:
        error = result.stderr.decode("utf-8", errors="replace").lower()
        if "nosuchlifecycleconfiguration" in error:
            return []
        raise StorageError("lifecycle_read_failed")
    try:
        payload = json.loads(result.stdout or b"{}")
    except json.JSONDecodeError as exc:
        raise StorageError("lifecycle_read_failed") from exc
    rules = payload.get("Rules") if isinstance(payload, dict) else None
    return [rule for rule in rules or [] if isinstance(rule, dict)]


def _rule_prefix(rule: dict[str, Any]) -> str | None:
    """The rule's prefix, or None when the rule is not a plain prefix filter."""
    flt = rule.get("Filter")
    if isinstance(flt, dict):
        if set(flt) - {"Prefix"}:
            return None  # tag or size filters could leave raw objects unexpired
        value = flt.get("Prefix")
    else:
        value = rule.get("Prefix")
    return value if isinstance(value, str) else None


def lifecycle_covers(rules: list[dict[str, Any]], *, rule_id: str, full_lane_prefix: str, full_raw_root: str) -> bool:
    """True when rule `rule_id` is enabled, prefix-scoped inside landing/raw/, covers the lane
    prefix, and expires objects within RAW_EXPIRE_DAYS days."""
    for rule in rules:
        if rule.get("ID") != rule_id or str(rule.get("Status", "")).lower() != "enabled":
            continue
        prefix = _rule_prefix(rule)
        if not prefix or not prefix.startswith(full_raw_root) or not full_lane_prefix.startswith(prefix):
            continue
        expiration = rule.get("Expiration")
        days = expiration.get("Days") if isinstance(expiration, dict) else None
        if isinstance(days, int) and not isinstance(days, bool) and 1 <= days <= RAW_EXPIRE_DAYS:
            return True
    return False


def _new_run_id(now: datetime) -> str:
    return now.strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(4)


@dataclass
class RawStore:
    store: ObjectStore
    lifecycle_rules: LifecycleReader | None = None  # injected in tests; defaults to the bucket's
    run_id: str = ""
    entries: list[dict[str, Any]] = field(default_factory=list)
    _verified: dict[str, str] = field(default_factory=dict)  # lane -> rule id verified this run
    _manifest_meta: dict[str, dict[str, Any]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.run_id:
            self.run_id = _new_run_id(datetime.now(timezone.utc))

    def _full(self, key: str) -> str:
        return "/".join(part for part in (self.store.prefix, key) if part)

    def _rules(self) -> list[dict[str, Any]]:
        reader = self.lifecycle_rules or (lambda: bucket_lifecycle_rules(self.store))
        try:
            return reader()
        except StorageError:
            raise AccessRefused("raw_lifecycle_unverified") from None

    def ensure_ready(self, packet: LanePacket) -> None:
        """Refuse before any API call unless the lifecycle rule is in place (R10)."""
        if not packet.keep_raw:
            return
        rule_id = packet.raw_lifecycle_rule
        if not rule_id:
            raise AccessRefused("raw_lifecycle_unverified")
        if self._verified.get(packet.lane) == rule_id:
            return
        covered = lifecycle_covers(
            self._rules(),
            rule_id=rule_id,
            full_lane_prefix=self._full(packet.raw_prefix),
            full_raw_root=self._full(RAW_ROOT),
        )
        if not covered:
            raise AccessRefused("raw_lifecycle_unverified")
        self._verified[packet.lane] = rule_id
        self._manifest_meta[packet.lane] = {
            "packet_version": packet.version,
            "lifecycle_rule": rule_id,
            "expire_days": RAW_EXPIRE_DAYS,
        }

    def put(self, packet: LanePacket, *, request_hash: str, body: bytes, fetched_at: float) -> str:
        """Write one API body as received. Only after `ensure_ready` passed for this packet."""
        if not packet.keep_raw or self._verified.get(packet.lane) != packet.raw_lifecycle_rule:
            raise AccessRefused("raw_lifecycle_unverified")
        day = datetime.fromtimestamp(fetched_at, tz=timezone.utc).date().isoformat()
        data = gzip.compress(body, mtime=0)
        base = f"{packet.raw_prefix}dt={day}/{self.run_id}/{request_hash}"
        key = f"{base}.json.gz"
        try:
            result = self.store.put_bytes(key, data, content_type="application/gzip")
        except StorageConflict:
            # Same request answered twice in one run with a different body: keep both.
            key = f"{base}-{hashlib.sha256(body).hexdigest()[:12]}.json.gz"
            result = self.store.put_bytes(key, data, content_type="application/gzip")
        self.entries.append(
            {
                "lane": packet.lane,
                "key": result.key,
                "sha256": result.sha256,
                "body_sha256": hashlib.sha256(body).hexdigest(),
                "request_hash": request_hash,
                "bytes": len(data),
                "fetched_at": datetime.fromtimestamp(fetched_at, tz=timezone.utc).isoformat(),
            }
        )
        return result.key

    def write_manifests(self) -> list[str]:
        """One manifest per lane that kept raw bodies this run. Returns the manifest keys."""
        keys: list[str] = []
        for lane in sorted({entry["lane"] for entry in self.entries}):
            objects = [
                {k: v for k, v in entry.items() if k != "lane"}
                for entry in self.entries
                if entry["lane"] == lane
            ]
            manifest = {
                "schema_version": "solo-empire.crawl-raw-manifest.v1",
                "lane": lane,
                "run_id": self.run_id,
                **self._manifest_meta.get(lane, {}),
                "objects": objects,
            }
            key = f"control/manifests/source={MANIFEST_SOURCE}/lane={lane}/run_id={self.run_id}.json"
            body = json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
            keys.append(self.store.put_bytes(key, body, content_type="application/json").key)
        return keys

    def erase_lane(self, packet: LanePacket | None = None, *, lane: str | None = None) -> int:
        """Delete every raw object of a lane now (R12). Returns how many objects were deleted."""
        name = packet.lane if packet is not None else lane
        if not name or not _LANE.match(name):
            raise AccessRefused("lane_name_invalid")
        prefix = f"{RAW_ROOT}crawl/{name}/"
        deleted = 0
        for key in self.store.list_keys(prefix):
            if key.startswith(prefix) and self.store.delete_key(key):
                deleted += 1
        return deleted
