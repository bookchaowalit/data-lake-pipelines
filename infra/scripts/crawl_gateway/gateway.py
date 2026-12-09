"""The crawl gateway: every fetch passes permission, packet, scope, robots, cache, rate and
stop-on-block before any data is returned (SPEC-001 v2, knowledge store
plans/scrape-gateway/SPEC-001-provider-scraping.md).

Phase 0 serves T2 (polite crawler) requests end to end and validates T1/T3 packets; the T1 API
adapters arrive in Phase 1 and reuse the same checks through `fetch(..., tier="T1")`.

The gateway owns its HTTP client: no environment proxies (`trust_env=False`), no auth, no
redirect following, and the cookie jar is cleared around every request. Each request connects to
the address that was resolved and checked as public (Host header and TLS SNI keep the name, so
the certificate is still verified for it): DNS rebinding cannot move the connection elsewhere.
Every request, including robots.txt, goes through one throttle that counts toward the per-run cap
and re-checks the denylist and suspension after any wait. One Gateway instance serialises its
fetches with a lock.
"""

from __future__ import annotations

import hashlib
import json
import ipaddress
import logging
import socket
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
from data_lake.storage import StorageError

from . import policy
from .errors import AccessRefused, CrawlRefusal, LaneSuspended, PacketInvalid
from .packet import LanePacket, load_packet, require_permission
from .raw import RawStore
from .records import minimise_record
from .robots import Robots
from .state import StateStore

log = logging.getLogger("crawl_gateway")

# httpx and httpcore log full request URLs at INFO/DEBUG; the public job log must not carry
# queries (R11, AC12).
for _name in ("httpx", "httpcore"):
    logging.getLogger(_name).setLevel(logging.WARNING)

MAX_CRAWL_DELAY_SECONDS = 3600.0


@dataclass(frozen=True)
class FetchResult:
    lane: str
    tier: str
    status_code: int
    text: str
    cache_hit: bool


@dataclass(frozen=True)
class ApiResult:
    lane: str
    status_code: int
    payload: Any
    cache_hit: bool
    fetched_at: float


def _json(text: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        return None


@dataclass
class _RobotsEntry:
    robots: Robots | None  # None = allow all (robots 404/410)
    fetched_at: float
    refusal: str | None = None  # remembered for the run when robots could not be read


def _request_target(url: httpx.URL) -> str:
    """Path and query exactly as httpx sends them (dot segments already removed)."""
    return url.raw_path.decode("ascii")


def _cache_target(url: httpx.URL) -> bytes:
    """Lossless target for the cache key: raw query pieces, stable-sorted by raw name only."""
    path, _, query = url.raw_path.partition(b"?")
    pieces = sorted(
        query.split(b"&") if query else [], key=lambda piece: piece.partition(b"=")[0]
    )
    return path + (b"?" + b"&".join(pieces) if pieces else b"")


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
        raw_store: RawStore | None = None,
    ) -> None:
        self.coverage_path = coverage_path
        # T1 raw copies (SPEC-001 v2.1 R6, R10): kept only when the packet says keep_raw and a
        # store is configured; the lifecycle rule is verified before the first call of a run.
        self.raw_store = raw_store
        self.packets_dir = packets_dir
        self.state = StateStore(state_dir)
        self._transport = transport
        self._clients: dict[str, httpx.Client] = {}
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
        self._suspended_now = False

    # ---- public API -------------------------------------------------------------------------

    def fetch(
        self, lane: str, url: str, *, tier: str, headers: dict[str, str] | None = None
    ) -> FetchResult:
        """T2: GET a public page through every check."""
        return self._guarded(lane, lambda: self._fetch(lane, url, tier=tier, headers=headers))

    def call_api(
        self,
        lane: str,
        url: str,
        *,
        body: bytes,
        sign: Callable[[bytes], dict[str, str]],
        validate: Callable[[Any, float], tuple[str, Any]],
        cache_scope: str = "",
    ) -> ApiResult:
        """T1: POST a JSON body to an official or partner API under its contract.

        `validate(payload, fetched_at)` returns (verdict, data): "ok" caches and returns the
        minimised data only; "auth_error" suspends the lane; "rate_limited" follows the 429 rule;
        any other verdict is refused and not cached. `sign(body)` returns the auth headers; only `Authorization` is used, and it is computed
        after the throttle wait so a signed timestamp is fresh. No robots check (the API terms
        govern), but packet, permission, host scope, denylist, suspension, daily quota, rate,
        run cap, block statuses and 429 rules all apply.
        """
        return self._guarded(
            lane, lambda: self._call_api(
                lane, url, body=body, sign=sign, validate=validate, cache_scope=cache_scope
            )
        )

    def _guarded(self, lane: str, run: Callable[[], Any]) -> Any:
        with self._lock:
            self._suspended_now = False
            try:
                return run()
            except CrawlRefusal as refusal:
                if isinstance(refusal, LaneSuspended) and self._suspended_now:
                    raise  # lane.suspended was just recorded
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

    def _call_api(
        self,
        lane: str,
        url: str,
        *,
        body: bytes,
        sign: Callable[[bytes], dict[str, str]],
        validate: Callable[[Any, float], tuple[str, Any]],
        cache_scope: str = "",
    ) -> ApiResult:
        packet, target = self._precheck(lane, url, "T1")
        host = target.host.lower()
        if packet.daily_call_quota < 1:
            raise PacketInvalid("packet_no_quota")
        key = hashlib.sha256(
            lane.encode() + b"\nPOST\n" + host.encode() + b"\n" + _cache_target(target) + b"\n" + body
            # A new packet version or field rule never reuses data minimised under the old one.
            + f"\nv{packet.version}|{sorted(packet.fields_allowed)}|{sorted(packet.personal_fields_kept)}".encode()
            + b"\nscope=" + cache_scope.encode()
        ).hexdigest()
        cached = self.state.cache_get(key, now=self.clock(), ttl_seconds=packet.cache_ttl_hours * 3600)
        if cached is not None:
            log.info("crawl api cache hit lane=%s host=%s", lane, host)
            # The cache holds only validated, minimised data and the time it was fetched.
            return ApiResult(lane, int(cached["status_code"]), _json(str(cached["text"])), True, float(cached["stored_at"]))
        headers = {"User-Agent": policy.USER_AGENT, "Content-Type": "application/json", "Accept": "application/json"}
        raw_store = self.raw_store
        if raw_store is not None:
            raw_store.ensure_ready(packet)  # before any request: no quota spent on a refusal
        sent: dict[str, LanePacket] = {}

        def reserve_and_sign() -> dict[str, str]:
            # Runs after the throttle wait: packet, coverage and live state are checked again,
            # and the quota day and the signed timestamp are both "now".
            current, _ = self._precheck(lane, url, "T1")
            if current.daily_call_quota < 1:
                raise PacketInvalid("packet_no_quota")
            if raw_store is not None:
                raw_store.ensure_ready(current)  # the packet may have changed during the wait
            sent["packet"] = current
            if self._run_requests.get(lane, 0) >= current.max_requests_per_run:
                raise AccessRefused("run_request_cap")  # the cap of the packet in force now
            last = self._last_request.get(host)
            needed = max(current.min_interval_seconds, policy.T1_MIN_INTERVAL_SECONDS)
            if last is not None and self.clock() - last < needed:
                self.sleep(last + needed - self.clock())  # a raised interval applies at once
                self._check_live_state(lane, host)
            if not self.state.consume_quota(
                lane, lambda: self.today().isoformat(), current.daily_call_quota
            ):
                raise AccessRefused("daily_quota_reached")
            value = sign(body).get("Authorization")
            return {"Authorization": value} if value else {}

        for attempt in range(2):
            interval = max(packet.min_interval_seconds, policy.T1_MIN_INTERVAL_SECONDS)
            response = self._send(
                lane, host, target, packet, interval, headers,
                method="POST", content=body, late_headers=reserve_and_sign,
            )
            fetched_at = self.clock()
            payload = _json(response.text)
            # Never scan JSON (a product title may say "captcha"); any other body, whatever the
            # status (200, 429, 503), is checked for a challenge page before retry or refusal.
            self._stop_if_blocked(lane, host, response, scan_body=payload is None)
            verdict, data = "rate_limited", None
            if response.status_code != 429:
                if not 200 <= response.status_code < 300:
                    raise AccessRefused(f"http_{response.status_code}")
                if payload is None:
                    raise AccessRefused("api_bad_json")
                self._keep_raw(sent.get("packet", packet), key, response.content, fetched_at)
                verdict, data = validate(payload, fetched_at)
            if verdict == "ok":
                self.state.cache_put(
                    key, now=fetched_at, status_code=response.status_code,
                    text=json.dumps(data, ensure_ascii=False),
                )
                log.info("crawl api ok lane=%s host=%s status=%s", lane, host, response.status_code)
                return ApiResult(lane, response.status_code, data, False, fetched_at)
            if verdict == "auth_error":
                self._suspend(lane, host, "api_auth_error")
            if verdict != "rate_limited":
                raise AccessRefused(verdict)  # not cached: a transient error is retried next run
            # HTTP 429 or an API-level rate-limit code: same rule, one back-off, the second suspends.
            self._count_429(lane, host)
            wait = policy.retry_after_seconds(response, now=self.clock())
            if wait > policy.RETRY_AFTER_CEILING_SECONDS:
                self._suspend(lane, host, "retry_after_too_long")
            self.sleep(wait)
            packet, target = self._precheck(lane, url, "T1")
        raise AccessRefused("api_rate_limited")  # unreachable: the second rate limit suspends

    def _keep_raw(self, packet: LanePacket, request_hash: str, body: bytes, fetched_at: float) -> None:
        """Keep a 2xx JSON body as received (R6 exception). A failed write is audited, not fatal:
        the minimised data is still valid and the quota is already spent."""
        if self.raw_store is None or not packet.keep_raw:
            return
        try:
            self.raw_store.put(packet, request_hash=request_hash, body=body, fetched_at=fetched_at)
        except (StorageError, OSError) as exc:
            self.state.audit("raw.write_failed", lane=packet.lane, reason=type(exc).__name__)
            log.warning("crawl raw copy not kept lane=%s reason=%s", packet.lane, type(exc).__name__)

    def erase_raw(self, lane: str, *, actor: str, note: str) -> int:
        """Takedown or erasure (R12): delete every raw object of the lane now."""
        if self.raw_store is None:
            raise AccessRefused("raw_store_missing")
        with self._lock:
            deleted = self.raw_store.erase_lane(lane=lane)
            self.state.audit("raw.erased", lane=lane, actor=actor, note=note, objects=deleted)
        log.info("crawl raw erased lane=%s objects=%s", lane, deleted)
        return deleted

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

    def _precheck(self, lane: str, url: str, tier: str) -> tuple[LanePacket, httpx.URL]:
        """Steps 1-4. Run before the first request and again before a retry."""
        packet = load_packet(self.packets_dir, lane, today=self.today())
        if packet.tier != tier:
            raise PacketInvalid("packet_tier_mismatch")
        require_permission(self.coverage_path, packet.coverage_product)
        try:
            target = httpx.URL(url)
        except (httpx.InvalidURL, TypeError, ValueError):
            raise AccessRefused("url_invalid") from None
        if target.scheme != "https":
            raise AccessRefused("scheme_not_allowed")
        if target.port not in (None, 443):
            raise AccessRefused("port_not_allowed")
        if target.userinfo:
            raise AccessRefused("userinfo_not_allowed")
        if target.host.lower() not in packet.allowed_hosts:
            raise AccessRefused("host_not_allowed")
        self._check_live_state(lane, target.host.lower())
        if policy.is_asset(target.path) and not packet.allow_assets:
            raise AccessRefused("asset_not_allowed")
        return packet, target

    def _check_live_state(self, lane: str, host: str) -> None:
        if self.state.is_denylisted(host):
            raise AccessRefused("host_denylisted")
        suspended = self.state.suspension(lane)
        if suspended:
            raise LaneSuspended(str(suspended.get("reason") or "suspended"))

    def _interval(self, packet: LanePacket, robots: Robots | None) -> float:
        delay = robots.crawl_delay if robots else 0.0
        if delay > MAX_CRAWL_DELAY_SECONDS:
            raise AccessRefused("crawl_delay_too_long")
        return max(packet.min_interval_seconds, policy.T2_MIN_INTERVAL_SECONDS, delay)

    def _fetch(
        self, lane: str, url: str, *, tier: str, headers: dict[str, str] | None
    ) -> FetchResult:
        packet, target = self._precheck(lane, url, tier)
        if tier != "T2":
            # T1/T3 adapters (Phase 1) call provider APIs under their own contracts.
            raise AccessRefused("t1_uses_call_api" if tier == "T1" else "tier_adapter_not_built")
        host = target.host.lower()
        sent_headers = policy.filter_headers(headers)

        # 5. Robots, checked against the target httpx will actually send.
        robots = self._robots_for(lane, host, packet)
        if robots is not None and not robots.can_fetch(_request_target(target)):
            raise AccessRefused("robots_disallow")
        interval = self._interval(packet, robots)

        # 6. Cache: lane, exact target, and the content-negotiation headers actually sent.
        vary = "\n".join(
            f"{k.lower()}={v}"
            for k, v in sorted(sent_headers.items())
            if k.lower() != "user-agent"
        )
        key = hashlib.sha256(
            lane.encode()
            + b"\nGET\n"
            + host.encode()
            + b"\n"
            + _cache_target(target)
            + b"\n"
            + vary.encode()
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
        response = self._send(lane, host, target, packet, interval, sent_headers)
        self._stop_if_blocked(lane, host, response)
        if response.status_code == 429:
            self._count_429(lane, host)
            wait = policy.retry_after_seconds(response, now=self.clock())
            if wait > policy.RETRY_AFTER_CEILING_SECONDS:
                self._suspend(lane, host, "retry_after_too_long")
            log.info(
                "crawl backing off lane=%s host=%s seconds=%s", lane, host, int(wait)
            )
            self.sleep(wait)
            packet, target = self._precheck(lane, url, tier)
            robots = self._robots_for(lane, host, packet)
            if robots is not None and not robots.can_fetch(_request_target(target)):
                raise AccessRefused("robots_disallow")
            interval = self._interval(packet, robots)
            response = self._send(lane, host, target, packet, interval, sent_headers)
            self._stop_if_blocked(lane, host, response)
            if response.status_code == 429:
                self._count_429(lane, host)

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

    def _public_address(self, host: str) -> str:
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
        return addresses[0]

    def _send(
        self,
        lane: str,
        host: str,
        target: httpx.URL,
        packet: LanePacket,
        interval: float,
        headers: dict[str, str],
        *,
        method: str = "GET",
        content: bytes | None = None,
        late_headers: Callable[[], dict[str, str]] | None = None,
    ) -> httpx.Response:
        count = self._run_requests.get(lane, 0)
        if count >= packet.max_requests_per_run:
            raise AccessRefused("run_request_cap")
        last = self._last_request.get(host)
        if last is not None:
            wait = last + interval - self.clock()
            if wait > 0:
                self.sleep(wait)
                self._check_live_state(lane, host)  # a takedown during the wait wins
        address = self._public_address(host)
        # late_headers run after the wait, so a signed timestamp is fresh when the request leaves.
        signed = late_headers() if late_headers else {}
        # Count and time the request as close to sending as possible (after quota and signing).
        self._run_requests[lane] = count + 1
        self._last_request[host] = self.clock()
        # One client (one connection pool) per host name: pools key on the pinned IP, so two
        # names on one IP would otherwise share a TLS connection verified for the other name.
        client = self._client_for(host)
        request = client.build_request(
            method,
            target.copy_with(host=address),
            headers={**headers, **signed, "Host": host},
            content=content,
            extensions={"sni_hostname": host},
        )
        client.cookies.clear()
        try:
            return client.send(request)
        except httpx.HTTPError:
            raise AccessRefused("network_error") from None
        finally:
            client.cookies.clear()

    def _client_for(self, host: str) -> httpx.Client:
        client = self._clients.get(host)
        if client is None:
            client = httpx.Client(
                transport=self._transport,
                trust_env=False,
                follow_redirects=False,
                timeout=policy.REQUEST_TIMEOUT_SECONDS,
            )
            self._clients[host] = client
        return client

    def _robots_for(self, lane: str, host: str, packet: LanePacket) -> Robots | None:
        now = self.clock()
        entry = self._robots.get(host)
        if entry is None or (
            entry.refusal is None and now - entry.fetched_at > policy.ROBOTS_TTL_SECONDS
        ):
            entry = self._load_robots(lane, host, packet, now)
            self._robots[host] = entry
        if entry.refusal:
            raise AccessRefused(entry.refusal)
        return entry.robots

    def _load_robots(
        self, lane: str, host: str, packet: LanePacket, now: float
    ) -> _RobotsEntry:
        floor = max(packet.min_interval_seconds, policy.T2_MIN_INTERVAL_SECONDS)
        try:
            response = self._send(
                lane,
                host,
                httpx.URL(f"https://{host}/robots.txt"),
                packet,
                floor,
                {"User-Agent": policy.USER_AGENT},
            )
        except AccessRefused as refusal:
            if refusal.reason == "network_error":
                return _RobotsEntry(None, now, "robots_unavailable")
            raise
        self._stop_if_blocked(lane, host, response)
        if response.status_code == 429:
            self._count_429(lane, host)
        if response.status_code in (404, 410):
            return _RobotsEntry(None, now)
        if response.status_code != 200:
            # 5xx, 429, other 3xx/4xx: fail closed for the rest of the run.
            return _RobotsEntry(None, now, "robots_unavailable")
        robots = Robots(response.text, policy.ROBOTS_AGENT)
        if robots.too_large:
            return _RobotsEntry(None, now, "robots_too_large")
        return _RobotsEntry(robots, now)

    def _count_429(self, lane: str, host: str) -> None:
        """One counter per lane for every 429 (robots and pages); the second suspends (R4)."""
        self._run_429[lane] = self._run_429.get(lane, 0) + 1
        if self._run_429[lane] >= 2:
            self._suspend(lane, host, "http_429_repeated")

    def _stop_if_blocked(
        self, lane: str, host: str, response: httpx.Response, *, scan_body: bool = True
    ) -> None:
        block = policy.detect_block(response, scan_body=scan_body)
        if block:
            self._suspend(lane, host, block)

    def _suspend(self, lane: str, host: str, reason: str) -> None:
        self.state.suspend(lane, reason, host)
        self._suspended_now = True
        log.warning(
            "crawl lane suspended lane=%s host=%s reason=%s", lane, host, reason
        )
        raise LaneSuspended(reason)
