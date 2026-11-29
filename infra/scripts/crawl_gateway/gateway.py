"""The crawl gateway: every fetch passes permission, packet, scope, robots, cache, rate and
stop-on-block before any data is returned (SPEC-001 v2, knowledge store
plans/scrape-gateway/SPEC-001-provider-scraping.md).

Phase 0 serves T2 (polite crawler) requests end to end and validates T1/T3 packets; the T1 API
adapters arrive in Phase 1 and reuse the same checks through `fetch(..., tier="T1")`.
"""

from __future__ import annotations

import hashlib
import logging
import time
import urllib.robotparser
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
from .state import StateStore

log = logging.getLogger("crawl_gateway")


@dataclass(frozen=True)
class FetchResult:
    lane: str
    tier: str
    status_code: int
    text: str
    cache_hit: bool


@dataclass
class _Robots:
    parser: (
        urllib.robotparser.RobotFileParser | None
    )  # None = allow all (robots 404/410)
    fetched_at: float


def _normalise(url: str) -> str:
    parts = urlsplit(url)
    query = urlencode(sorted(parse_qsl(parts.query, keep_blank_values=True)))
    return urlunsplit(
        (parts.scheme.lower(), parts.netloc.lower(), parts.path or "/", query, "")
    )


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


class Gateway:
    def __init__(
        self,
        *,
        coverage_path: Path,
        packets_dir: Path,
        state_dir: Path,
        client: httpx.Client,
        hmac_key: bytes,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        today: Callable[[], date] = _utc_today,
    ) -> None:
        self.coverage_path = coverage_path
        self.packets_dir = packets_dir
        self.state = StateStore(state_dir)
        self.client = client
        self.hmac_key = hmac_key
        self.clock = clock
        self.sleep = sleep
        self.today = today
        self._robots: dict[str, _Robots] = {}
        self._last_request: dict[str, float] = {}
        self._run_requests: dict[str, int] = {}
        self._run_429: dict[str, int] = {}

    # ---- public API -------------------------------------------------------------------------

    def fetch(
        self, lane: str, url: str, *, tier: str, headers: dict[str, str] | None = None
    ) -> FetchResult:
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
        self.state.clear_suspension(lane, actor=actor, note=note)
        self._run_429.pop(lane, None)
        log.info("crawl lane cleared lane=%s", lane)

    def denylist_host(self, host: str, *, actor: str, note: str) -> None:
        self.state.denylist(host.lower(), actor=actor, note=note)
        log.info("crawl host denylisted")

    # ---- the pipeline -----------------------------------------------------------------------

    def _fetch(
        self, lane: str, url: str, *, tier: str, headers: dict[str, str] | None
    ) -> FetchResult:
        # 1-2. Packet, then the coverage permission it points at. No socket before this passes.
        packet = load_packet(self.packets_dir, lane, today=self.today())
        if packet.tier != tier:
            raise PacketInvalid("packet_tier_mismatch")
        require_permission(self.coverage_path, packet.coverage_product)

        # 3. Scope.
        parts = urlsplit(url)
        if parts.scheme != "https":
            raise AccessRefused("scheme_not_allowed")
        host = (parts.hostname or "").lower()
        if host not in packet.allowed_hosts:
            raise AccessRefused("host_not_allowed")
        if self.state.is_denylisted(host):
            raise AccessRefused("host_denylisted")

        # 4. Lane state.
        suspended = self.state.suspension(lane)
        if suspended:
            raise LaneSuspended(str(suspended.get("reason") or "suspended"))

        if tier != "T2":
            # T1/T3 adapters (Phase 1) call provider APIs under their own contracts.
            raise AccessRefused("tier_adapter_not_built")

        # 5. Robots.
        crawl_delay = self._check_robots(host, url)

        # 6. Cache.
        key = hashlib.sha256(f"{lane}\nGET\n{_normalise(url)}".encode()).hexdigest()
        cached = self.state.cache_get(
            key, now=self.clock(), ttl_seconds=packet.cache_ttl_hours * 3600
        )
        if cached is not None:
            log.info("crawl cache hit lane=%s host=%s", lane, host)
            return FetchResult(
                lane, tier, int(cached["status_code"]), str(cached["text"]), True
            )

        # 7-10. Rate, request, response check (with one 429 back-off).
        interval = max(
            packet.min_interval_seconds, policy.T2_MIN_INTERVAL_SECONDS, crawl_delay
        )
        response = self._request(lane, host, url, packet, interval, headers)
        if response.status_code == 429:
            self._run_429[lane] = self._run_429.get(lane, 0) + 1
            wait = policy.retry_after_seconds(response)
            if self._run_429[lane] >= 2:
                self._suspend(lane, host, "http_429_repeated")
            if wait > policy.RETRY_AFTER_CEILING_SECONDS:
                self._suspend(lane, host, "retry_after_too_long")
            log.info(
                "crawl backing off lane=%s host=%s seconds=%s", lane, host, int(wait)
            )
            self.sleep(wait)
            response = self._request(lane, host, url, packet, interval, headers)
            if response.status_code == 429:
                self._suspend(lane, host, "http_429_repeated")

        block = policy.detect_block(response)
        if block:
            self._suspend(lane, host, block)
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

    def _request(
        self,
        lane: str,
        host: str,
        url: str,
        packet: LanePacket,
        interval: float,
        headers: dict[str, str] | None,
    ) -> httpx.Response:
        count = self._run_requests.get(lane, 0)
        if count >= packet.max_requests_per_run:
            raise AccessRefused("run_request_cap")
        last = self._last_request.get(host)
        if last is not None:
            wait = last + interval - self.clock()
            if wait > 0:
                self.sleep(wait)
        self._run_requests[lane] = count + 1
        self._last_request[host] = self.clock()
        try:
            return self.client.get(
                url,
                headers=policy.filter_headers(headers),
                timeout=policy.REQUEST_TIMEOUT_SECONDS,
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise AccessRefused("network_error") from None

    def _check_robots(self, host: str, url: str) -> float:
        now = self.clock()
        entry = self._robots.get(host)
        if entry is None or now - entry.fetched_at > policy.ROBOTS_TTL_SECONDS:
            entry = self._load_robots(host, now)
            self._robots[host] = entry
        if entry.parser is None:
            return 0.0
        if not entry.parser.can_fetch(policy.ROBOTS_AGENT, url):
            raise AccessRefused("robots_disallow")
        delay = entry.parser.crawl_delay(policy.ROBOTS_AGENT)
        return float(delay) if delay else 0.0

    def _load_robots(self, host: str, now: float) -> _Robots:
        try:
            response = self.client.get(
                f"https://{host}/robots.txt",
                headers={"User-Agent": policy.USER_AGENT},
                timeout=policy.REQUEST_TIMEOUT_SECONDS,
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise AccessRefused("robots_unavailable") from None
        if response.status_code in (404, 410):
            return _Robots(None, now)
        if response.status_code >= 500 or 300 <= response.status_code < 400:
            raise AccessRefused("robots_unavailable")
        if response.status_code in (401, 403):
            # Conservative: a protected robots file is read as "do not crawl".
            raise AccessRefused("robots_disallow")
        if response.status_code != 200:
            raise AccessRefused("robots_unavailable")
        parser = urllib.robotparser.RobotFileParser()
        parser.parse(response.text.splitlines())
        return _Robots(parser, now)

    def _suspend(self, lane: str, host: str, reason: str) -> None:
        self.state.suspend(lane, reason, host)
        log.warning(
            "crawl lane suspended lane=%s host=%s reason=%s", lane, host, reason
        )
        raise LaneSuspended(reason)
