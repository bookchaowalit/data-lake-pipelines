"""The crawl gateway: every fetch passes permission, packet, scope, robots, cache, rate and
stop-on-block before any data is returned (SPEC-001 v2, knowledge store
plans/scrape-gateway/SPEC-001-provider-scraping.md).

Phase 0 serves T2 (polite crawler) requests end to end and validates T1/T3 packets; the T1 API
adapters arrive in Phase 1 and reuse the same checks through `fetch(..., tier="T1")`.

The gateway owns its HTTP client: no environment proxies (`trust_env=False`), no auth, no
redirect following, and the cookie jar is cleared before every request. Every request, including
robots.txt, goes through one throttle that counts toward the per-run cap. One Gateway instance
serialises its fetches with a lock, so concurrent callers cannot exceed the cap or the interval.
"""

from __future__ import annotations

import hashlib
import ipaddress
import logging
import socket
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

from . import policy
from .errors import AccessRefused, CrawlRefusal, LaneSuspended, PacketInvalid
from .packet import LanePacket, load_packet, require_permission
from .records import minimise_record
from .robots import Robots
from .state import StateStore

log = logging.getLogger("crawl_gateway")

# httpx and httpcore log full request URLs at INFO/DEBUG; the public job log must not carry
# queries (R11, AC12).
for _name in ("httpx", "httpcore"):
    logging.getLogger(_name).setLevel(logging.WARNING)


@dataclass(frozen=True)
class FetchResult:
    lane: str
    tier: str
    status_code: int
    text: str
    cache_hit: bool


@dataclass
class _RobotsEntry:
    robots: Robots | None  # None = allow all (robots 404/410)
    fetched_at: float
    refusal: str | None = None  # remembered for the run when robots could not be read


def _normalise(url: str) -> str:
    parts = urlsplit(url)
    # Stable sort by name only: distinct names in any order are equivalent, repeated names keep
    # their value order (servers may read them positionally).
    pairs = sorted(parse_qsl(parts.query, keep_blank_values=True), key=lambda kv: kv[0])
    return urlunsplit(
        (
            parts.scheme.lower(),
            parts.netloc.lower(),
            parts.path or "/",
            urlencode(pairs),
            "",
        )
    )


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


def _resolve(host: str) -> list[str]:
    return sorted(
        {
            str(info[4][0])
            for info in socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP)
        }
    )


class Gateway:
    def __init__(
        self,
        *,
        coverage_path: Path,
        packets_dir: Path,
        state_dir: Path,
        hmac_key: bytes,
        transport: httpx.BaseTransport | None = None,
        resolver: Callable[[str], list[str]] = _resolve,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        today: Callable[[], date] = _utc_today,
    ) -> None:
        self.coverage_path = coverage_path
        self.packets_dir = packets_dir
        self.state = StateStore(state_dir)
        self.client = httpx.Client(
            transport=transport,
            trust_env=False,
            follow_redirects=False,
            timeout=policy.REQUEST_TIMEOUT_SECONDS,
        )
        self.hmac_key = hmac_key
        self.resolver = resolver
        self.clock = clock
        self.sleep = sleep
        self.today = today
        self._lock = threading.RLock()
        self._robots: dict[str, _RobotsEntry] = {}
        self._last_request: dict[str, float] = {}
        self._run_requests: dict[str, int] = {}
        self._run_429: dict[str, int] = {}

    # ---- public API -------------------------------------------------------------------------

    def fetch(
        self, lane: str, url: str, *, tier: str, headers: dict[str, str] | None = None
    ) -> FetchResult:
        with self._lock:
            try:
                return self._fetch(lane, url, tier=tier, headers=headers)
            except LaneSuspended:
                raise
            except CrawlRefusal as refusal:
                self.state.audit(
                    "fetch.refused",
                    lane=lane,
                    reason=refusal.reason,
                    kind=type(refusal).__name__,
                )
                log.warning(
                    "crawl refused lane=%s kind=%s reason=%s",
                    lane,
                    type(refusal).__name__,
                    refusal.reason,
                )
                raise

    def minimise(self, lane: str, record: dict[str, Any]) -> dict[str, Any]:
        packet = load_packet(self.packets_dir, lane, today=self.today())
        return minimise_record(
            record,
            fields_allowed=packet.fields_allowed,
            personal_fields_kept=packet.personal_fields_kept,
            hmac_key=self.hmac_key,
        )

    def clear_suspension(self, lane: str, *, actor: str, note: str) -> None:
        with self._lock:
            self.state.clear_suspension(lane, actor=actor, note=note)
            self._run_429.pop(lane, None)
        log.info("crawl lane cleared lane=%s", lane)

    def denylist_host(self, host: str, *, actor: str, note: str) -> None:
        self.state.denylist(host.lower(), actor=actor, note=note)
        log.info("crawl host denylisted")

    def sweep_cache(self, *, max_age_hours: float) -> int:
        return self.state.cache_sweep(
            now=self.clock(), max_age_seconds=max_age_hours * 3600
        )

    # ---- the pipeline -----------------------------------------------------------------------

    def _precheck(self, lane: str, url: str, tier: str) -> tuple[LanePacket, str]:
        """Steps 1-4. Run before the first request and again before a retry."""
        packet = load_packet(self.packets_dir, lane, today=self.today())
        if packet.tier != tier:
            raise PacketInvalid("packet_tier_mismatch")
        require_permission(self.coverage_path, packet.coverage_product)
        parts = urlsplit(url)
        if parts.scheme != "https":
            raise AccessRefused("scheme_not_allowed")
        try:
            port = parts.port
        except ValueError:
            raise AccessRefused("port_not_allowed") from None
        if port not in (None, 443) or parts.username or parts.password:
            raise AccessRefused(
                "port_not_allowed"
                if port not in (None, 443)
                else "userinfo_not_allowed"
            )
        host = (parts.hostname or "").lower()
        if host not in packet.allowed_hosts:
            raise AccessRefused("host_not_allowed")
        if self.state.is_denylisted(host):
            raise AccessRefused("host_denylisted")
        if policy.is_asset(parts.path) and not packet.allow_assets:
            raise AccessRefused("asset_not_allowed")
        suspended = self.state.suspension(lane)
        if suspended:
            raise LaneSuspended(str(suspended.get("reason") or "suspended"))
        return packet, host

    def _fetch(
        self, lane: str, url: str, *, tier: str, headers: dict[str, str] | None
    ) -> FetchResult:
        packet, host = self._precheck(lane, url, tier)
        if tier != "T2":
            # T1/T3 adapters (Phase 1) call provider APIs under their own contracts.
            raise AccessRefused("tier_adapter_not_built")
        base_interval = max(packet.min_interval_seconds, policy.T2_MIN_INTERVAL_SECONDS)

        # 5. Robots (its request is throttled and counted like any other).
        robots = self._robots_for(lane, host, packet, base_interval)
        if robots is not None and not robots.can_fetch(url):
            raise AccessRefused("robots_disallow")
        interval = max(base_interval, robots.crawl_delay if robots else 0.0)

        # 6. Cache.
        language = next(
            (v for k, v in (headers or {}).items() if k.lower() == "accept-language"),
            "",
        )
        key = hashlib.sha256(
            f"{lane}\nGET\n{_normalise(url)}\n{language.lower()}".encode()
        ).hexdigest()
        cached = self.state.cache_get(
            key, now=self.clock(), ttl_seconds=packet.cache_ttl_hours * 3600
        )
        if cached is not None:
            log.info("crawl cache hit lane=%s host=%s", lane, host)
            return FetchResult(
                lane, tier, int(cached["status_code"]), str(cached["text"]), True
            )

        # 7-10. Request; every response is checked for a block signal before anything else.
        response = self._send(
            lane, host, url, packet, interval, policy.filter_headers(headers)
        )
        self._stop_if_blocked(lane, host, response)
        if response.status_code == 429:
            self._run_429[lane] = self._run_429.get(lane, 0) + 1
            if self._run_429[lane] >= 2:
                self._suspend(lane, host, "http_429_repeated")
            wait = policy.retry_after_seconds(response, now=self.clock())
            if wait > policy.RETRY_AFTER_CEILING_SECONDS:
                self._suspend(lane, host, "retry_after_too_long")
            log.info(
                "crawl backing off lane=%s host=%s seconds=%s", lane, host, int(wait)
            )
            self.sleep(wait)
            packet, host = self._precheck(lane, url, tier)
            response = self._send(
                lane, host, url, packet, interval, policy.filter_headers(headers)
            )
            self._stop_if_blocked(lane, host, response)
            if response.status_code == 429:
                self._run_429[lane] += 1
                self._suspend(lane, host, "http_429_repeated")

        if 300 <= response.status_code < 400:
            raise AccessRefused("redirect_not_followed")
        if not 200 <= response.status_code < 300:
            raise AccessRefused(f"http_{response.status_code}")

        text = response.text
        self.state.cache_put(
            key, now=self.clock(), status_code=response.status_code, text=text
        )
        log.info("crawl ok lane=%s host=%s status=%s", lane, host, response.status_code)
        return FetchResult(lane, tier, response.status_code, text, False)

    def _check_public(self, host: str) -> None:
        try:
            addresses = self.resolver(host)
        except (OSError, UnicodeError):
            raise AccessRefused("dns_error") from None
        if not addresses:
            raise AccessRefused("dns_error")
        for address in addresses:
            try:
                ip = ipaddress.ip_address(address)
            except ValueError:
                raise AccessRefused("dns_error") from None
            if not ip.is_global:
                raise AccessRefused("destination_not_public")

    def _send(
        self,
        lane: str,
        host: str,
        url: str,
        packet: LanePacket,
        interval: float,
        headers: dict[str, str],
    ) -> httpx.Response:
        count = self._run_requests.get(lane, 0)
        if count >= packet.max_requests_per_run:
            raise AccessRefused("run_request_cap")
        self._check_public(host)
        last = self._last_request.get(host)
        if last is not None:
            wait = last + interval - self.clock()
            if wait > 0:
                self.sleep(wait)
        self._run_requests[lane] = count + 1
        self._last_request[host] = self.clock()
        self.client.cookies.clear()
        try:
            response = self.client.get(url, headers=headers)
        except httpx.HTTPError:
            raise AccessRefused("network_error") from None
        finally:
            self.client.cookies.clear()
        return response

    def _robots_for(
        self, lane: str, host: str, packet: LanePacket, interval: float
    ) -> Robots | None:
        now = self.clock()
        entry = self._robots.get(host)
        if entry is None or (
            entry.refusal is None and now - entry.fetched_at > policy.ROBOTS_TTL_SECONDS
        ):
            entry = self._load_robots(lane, host, packet, interval, now)
            self._robots[host] = entry
        if entry.refusal:
            raise AccessRefused(entry.refusal)
        return entry.robots

    def _load_robots(
        self, lane: str, host: str, packet: LanePacket, interval: float, now: float
    ) -> _RobotsEntry:
        try:
            response = self._send(
                lane,
                host,
                f"https://{host}/robots.txt",
                packet,
                interval,
                {"User-Agent": policy.USER_AGENT},
            )
        except AccessRefused as refusal:
            if refusal.reason in (
                "run_request_cap",
                "destination_not_public",
                "dns_error",
            ):
                raise
            return _RobotsEntry(None, now, "robots_unavailable")
        self._stop_if_blocked(lane, host, response)
        if response.status_code in (404, 410):
            return _RobotsEntry(None, now)
        if response.status_code != 200:
            # 5xx, 429, other 3xx/4xx: fail closed for the rest of the run.
            return _RobotsEntry(None, now, "robots_unavailable")
        return _RobotsEntry(Robots(response.text, policy.ROBOTS_AGENT), now)

    def _stop_if_blocked(self, lane: str, host: str, response: httpx.Response) -> None:
        block = policy.detect_block(response)
        if block:
            self._suspend(lane, host, block)

    def _suspend(self, lane: str, host: str, reason: str) -> None:
        self.state.suspend(lane, reason, host)
        log.warning(
            "crawl lane suspended lane=%s host=%s reason=%s", lane, host, reason
        )
        raise LaneSuspended(reason)
