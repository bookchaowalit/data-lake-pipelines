#!/usr/bin/env python3
"""Tests for the crawl gateway (SPEC-001 v2, Phase 0: AC1-AC12, no network, no spend).

Every test uses an httpx.MockTransport that records requests, so "no request was sent" is
checked by counting, never assumed.
"""

from __future__ import annotations

import io
import json
import logging
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
import yaml

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from crawl_gateway import (  # noqa: E402
    USER_AGENT,
    AccessRefused,
    Gateway,
    LaneSuspended,
    PacketInvalid,
    PermissionDenied,
    minimise_record,
)

LANE = "competitor-sites-th"
HOST = "shop.example.co.th"
TODAY = date(2026, 11, 29)


def _packet(**overrides: Any) -> dict[str, Any]:
    checks = {
        name: {"result": "pass", "note": "test"}
        for name in (
            "tos_reviewed",
            "robots_allows",
            "no_access_control",
            "no_login_data",
            "pdpa_minimised",
            "pdpa_lia",
            "ropa_recorded",
            "copyright_facts_only",
            "retention_set",
            "takedown_contact",
            "commercial_use",
        )
    }
    payload: dict[str, Any] = {
        "schema_version": "solo-empire.crawl-legal-packet.v1",
        "lane": LANE,
        "coverage_product": "marketplace",
        "tier": "T2",
        "status": "approved",
        "version": 1,
        "review_by": "2027-05-29",
        "allowed_hosts": [HOST],
        "limits": {
            "min_interval_seconds": 2,
            "max_requests_per_run": 50,
            "cache_ttl_hours": 20,
        },
        "fields_allowed": ["url", "title", "price"],
        "personal_fields_kept": [],
        "checks": checks,
        "approval": {
            "approved_by": "owner",
            "approved_at": "2026-11-29",
            "decision_note": "test",
        },
    }
    payload.update(overrides)
    return payload


def _coverage(status: str = "bounded") -> dict[str, Any]:
    return {
        "schema_version": "solo-empire.scraping-data-coverage.v1",
        "products": [
            {"id": "marketplace", "permission": {"status": status, "basis": "test"}}
        ],
    }


class FakeClock:
    def __init__(self) -> None:
        self.now = 1_000.0
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


Handler = Callable[[httpx.Request], httpx.Response]


def _ok_page(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        200, text="<html><body>price 100</body></html>", request=request
    )


class CrawlGatewayTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.base = Path(self._tmp.name)
        self.packets = self.base / "packets"
        self.packets.mkdir()
        self.coverage_path = self.base / "coverage.yaml"
        self.state_dir = self.base / "state"
        self.requests: list[httpx.Request] = []
        self.clock = FakeClock()
        self.robots_text: str | None = "User-agent: *\nAllow: /\n"
        self.robots_status = 200
        self.page: Handler = _ok_page
        self.write_coverage("bounded")
        self.write_packet(_packet())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def write_coverage(self, status: str) -> None:
        self.coverage_path.write_text(
            yaml.safe_dump(_coverage(status)), encoding="utf-8"
        )

    def write_packet(self, payload: dict[str, Any]) -> None:
        (self.packets / f"{LANE}.yaml").write_text(
            yaml.safe_dump(payload), encoding="utf-8"
        )

    def _handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path == "/robots.txt":
            if self.robots_status == 404:
                return httpx.Response(404, request=request)
            if self.robots_status >= 500:
                return httpx.Response(self.robots_status, request=request)
            return httpx.Response(200, text=self.robots_text or "", request=request)
        return self.page(request)

    def gateway(self) -> Gateway:
        client = httpx.Client(
            transport=httpx.MockTransport(self._handler), follow_redirects=False
        )
        return Gateway(
            coverage_path=self.coverage_path,
            packets_dir=self.packets,
            state_dir=self.state_dir,
            client=client,
            clock=self.clock.time,
            sleep=self.clock.sleep,
            today=lambda: TODAY,
            hmac_key=b"test-key",
        )

    def page_requests(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path != "/robots.txt"]

    # AC1
    def test_ac1_unapproved_coverage_status_sends_nothing(self) -> None:
        for status in ("conditional", "blocked", "unknown"):
            with self.subTest(status=status):
                self.requests.clear()
                self.write_coverage(status)
                with self.assertRaises(PermissionDenied):
                    self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
                self.assertEqual(self.requests, [])

    def test_ac1_unknown_coverage_product_is_denied(self) -> None:
        self.write_packet(_packet(coverage_product="nope"))
        with self.assertRaises(PermissionDenied):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(self.requests, [])

    # AC2
    def test_ac2_invalid_packets_send_nothing(self) -> None:
        failing_check = _packet()
        failing_check["checks"]["no_access_control"] = {
            "result": "fail",
            "note": "login wall",
        }
        missing_check = _packet()
        del missing_check["checks"]["ropa_recorded"]
        cases = {
            "draft": _packet(status="draft"),
            "revoked": _packet(status="revoked"),
            "expired": _packet(review_by="2026-11-28"),
            "check_fail": failing_check,
            "check_missing": missing_check,
            "lane_mismatch": _packet(lane="other-lane"),
            "t2_floor_violated_is_fine_but_bad_tier": _packet(tier="T9"),
        }
        for name, payload in cases.items():
            with self.subTest(case=name):
                self.requests.clear()
                self.write_packet(payload)
                with self.assertRaises(PacketInvalid):
                    self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
                self.assertEqual(self.requests, [])

    def test_ac2_missing_packet_and_tier_mismatch(self) -> None:
        with self.assertRaises(PacketInvalid):
            self.gateway().fetch("no-such-lane", f"https://{HOST}/p/1", tier="T2")
        with self.assertRaises(PacketInvalid):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T1")
        self.assertEqual(self.requests, [])

    # AC3
    def test_ac3_host_outside_allowed_hosts_is_refused(self) -> None:
        for url in (
            "https://evil.example.com/p/1",
            f"https://sub.{HOST}/p/1",
            f"http://{HOST}/p/1",
        ):
            with self.subTest(url=url):
                with self.assertRaises(AccessRefused) as ctx:
                    self.gateway().fetch(LANE, url, tier="T2")
                self.assertIn(
                    ctx.exception.reason, {"host_not_allowed", "scheme_not_allowed"}
                )
        self.assertEqual(self.requests, [])

    # AC4
    def test_ac4_robots_disallow_is_refused(self) -> None:
        self.robots_text = "User-agent: *\nDisallow: /p/\n"
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "robots_disallow")
        self.assertEqual(self.page_requests(), [])

    def test_ac4_robots_disallow_for_our_agent_only(self) -> None:
        self.robots_text = "User-agent: bookchaowalit-crawler\nDisallow: /\n\nUser-agent: *\nAllow: /\n"
        with self.assertRaises(AccessRefused):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(self.page_requests(), [])

    def test_ac4_robots_5xx_fails_closed(self) -> None:
        self.robots_status = 503
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "robots_unavailable")
        self.assertEqual(self.page_requests(), [])

    def test_ac4_robots_404_allows(self) -> None:
        self.robots_status = 404
        result = self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(result.status_code, 200)
        self.assertEqual(len(self.page_requests()), 1)

    # AC5
    def test_ac5_crawl_delay_raises_interval(self) -> None:
        self.robots_text = "User-agent: *\nCrawl-delay: 10\nAllow: /\n"
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        self.assertEqual(self.clock.sleeps, [10.0])

    def test_ac5_t2_interval_floor_is_two_seconds(self) -> None:
        packet = _packet()
        packet["limits"]["min_interval_seconds"] = 0.1
        self.write_packet(packet)
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        self.assertEqual(self.clock.sleeps, [2.0])

    def test_ac5_max_requests_per_run(self) -> None:
        packet = _packet()
        packet["limits"]["max_requests_per_run"] = 1
        self.write_packet(packet)
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        with self.assertRaises(AccessRefused) as ctx:
            gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        self.assertEqual(ctx.exception.reason, "run_request_cap")
        self.assertEqual(len(self.page_requests()), 1)

    # AC6
    def test_ac6_block_signals_suspend_the_lane(self) -> None:
        def status(code: int) -> Handler:
            return lambda r: httpx.Response(code, text="no", request=r)

        cases: dict[str, Handler] = {
            "http_403": status(403),
            "http_401": status(401),
            "http_451": status(451),
            "challenge": lambda r: httpx.Response(
                200, text='<div class="g-recaptcha" data-sitekey="x"></div>', request=r
            ),
            "cloudflare": lambda r: httpx.Response(
                503,
                text="<script src='/cdn-cgi/challenge-platform/x'></script>",
                request=r,
            ),
            "login_redirect": lambda r: httpx.Response(
                302, headers={"location": f"https://{HOST}/login?next=/p/1"}, request=r
            ),
        }
        for name, handler in cases.items():
            with self.subTest(case=name):
                self.state_dir = self.base / f"state-{name}"
                self.requests.clear()
                self.page = handler
                gw = self.gateway()
                with self.assertRaises(LaneSuspended):
                    gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
                pages_before = len(self.page_requests())
                with self.assertRaises(LaneSuspended):
                    self.gateway().fetch(LANE, f"https://{HOST}/p/2", tier="T2")
                self.assertEqual(len(self.page_requests()), pages_before)
                audit = (
                    (self.state_dir / "audit.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                )
                events = [json.loads(line)["event"] for line in audit]
                self.assertIn("lane.suspended", events)

    def test_ac6_suspension_survives_and_can_be_cleared(self) -> None:
        self.page = lambda r: httpx.Response(403, request=r)
        with self.assertRaises(LaneSuspended):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.page = _ok_page
        gw = self.gateway()
        gw.clear_suspension(LANE, actor="owner", note="packet reviewed")
        self.assertEqual(
            gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2").status_code, 200
        )

    # AC7
    def test_ac7_one_429_backs_off_and_retries_once(self) -> None:
        calls = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(
                    429, headers={"retry-after": "120"}, request=request
                )
            return _ok_page(request)

        self.page = handler
        result = self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(result.status_code, 200)
        self.assertIn(120.0, self.clock.sleeps)
        self.assertEqual(len(self.page_requests()), 2)

    def test_ac7_retry_after_floor_is_sixty_seconds(self) -> None:
        calls = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(
                    429, headers={"retry-after": "1"}, request=request
                )
            return _ok_page(request)

        self.page = handler
        self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertIn(60.0, self.clock.sleeps)

    def test_ac7_second_429_suspends(self) -> None:
        self.page = lambda r: httpx.Response(
            429, headers={"retry-after": "5"}, request=r
        )
        with self.assertRaises(LaneSuspended):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(len(self.page_requests()), 2)

    # AC8
    def test_ac8_honest_agent_and_no_credentials(self) -> None:
        self.gateway().fetch(
            LANE,
            f"https://{HOST}/p/1",
            tier="T2",
            headers={
                "Cookie": "session=abc",
                "Authorization": "Bearer x",
                "User-Agent": "Mozilla/5.0 Chrome",
                "X-Forwarded-For": "1.2.3.4",
                "Accept-Language": "th",
            },
        )
        sent = self.page_requests()[0]
        self.assertEqual(sent.headers["user-agent"], USER_AGENT)
        self.assertNotIn("cookie", sent.headers)
        self.assertNotIn("authorization", sent.headers)
        self.assertNotIn("x-forwarded-for", sent.headers)
        self.assertEqual(sent.headers["accept-language"], "th")
        self.assertIn("bookchaowalit.com/crawler", USER_AGENT)

    # AC9
    def test_ac9_cache_hit_sends_no_request(self) -> None:
        gw = self.gateway()
        first = gw.fetch(LANE, f"https://{HOST}/p/1?b=2&a=1", tier="T2")
        second = gw.fetch(LANE, f"https://{HOST}/p/1?a=1&b=2", tier="T2")
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)
        self.assertEqual(second.text, first.text)
        self.assertEqual(len(self.page_requests()), 1)

    def test_ac9_cache_expires_after_ttl(self) -> None:
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.clock.now += 21 * 3600
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(len(self.page_requests()), 2)

    # AC10
    def test_ac10_record_minimisation(self) -> None:
        record = {
            "url": "https://x/p/1",
            "title": "Watch",
            "price": 100,
            "seller_note": "extra",
            "reviewer_name": "Somchai",
        }
        out = minimise_record(
            record,
            fields_allowed=["url", "title", "price"],
            personal_fields_kept=[],
            hmac_key=b"k",
        )
        self.assertEqual(out, {"url": "https://x/p/1", "title": "Watch", "price": 100})

    def test_ac10_personal_field_in_allowlist_without_lia_is_dropped(self) -> None:
        out = minimise_record(
            {"price": 1, "reviewer_name": "Somchai"},
            fields_allowed=["price", "reviewer_name"],
            personal_fields_kept=[],
            hmac_key=b"k",
        )
        self.assertEqual(out, {"price": 1})

    def test_ac10_kept_personal_field_is_hashed(self) -> None:
        out = minimise_record(
            {"price": 1, "reviewer_name": "Somchai"},
            fields_allowed=["price", "reviewer_name"],
            personal_fields_kept=["reviewer_name"],
            hmac_key=b"k",
        )
        self.assertEqual(out["price"], 1)
        self.assertNotEqual(out["reviewer_name"], "Somchai")
        self.assertRegex(out["reviewer_name"], r"^hmac:[0-9a-f]{64}$")

    def test_ac10_gateway_minimise_uses_packet(self) -> None:
        gw = self.gateway()
        out = gw.minimise(
            LANE, {"url": "u", "title": "t", "price": 1, "phone": "0812345678"}
        )
        self.assertEqual(out, {"url": "u", "title": "t", "price": 1})

    # AC11
    def test_ac11_denylisted_host_is_refused(self) -> None:
        gw = self.gateway()
        gw.denylist_host(HOST, actor="owner", note="takedown request")
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "host_denylisted")
        self.assertEqual(self.requests, [])

    # AC12
    def test_ac12_logs_carry_no_query_header_or_body(self) -> None:
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        logger = logging.getLogger("crawl_gateway")
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
        try:
            self.page = lambda r: httpx.Response(
                200, text="SECRET-BODY-TEXT", request=r
            )
            gw = self.gateway()
            gw.fetch(
                LANE,
                f"https://{HOST}/p/1?q=SECRET-QUERY",
                tier="T2",
                headers={"Accept-Language": "SECRET-HDR"},
            )
            self.page = lambda r: httpx.Response(
                403, text="SECRET-BODY-TEXT", request=r
            )
            with self.assertRaises(LaneSuspended):
                gw.fetch(LANE, f"https://{HOST}/p/2?q=SECRET-QUERY", tier="T2")
        finally:
            logger.removeHandler(handler)
        output = stream.getvalue()
        self.assertTrue(output, "expected some log output")
        for secret in ("SECRET-QUERY", "SECRET-HDR", "SECRET-BODY-TEXT"):
            self.assertNotIn(secret, output)
        audit = (self.state_dir / "audit.jsonl").read_text(encoding="utf-8")
        for secret in ("SECRET-QUERY", "SECRET-HDR", "SECRET-BODY-TEXT"):
            self.assertNotIn(secret, audit)

    def test_audit_lines_have_time_lane_reason(self) -> None:
        self.page = lambda r: httpx.Response(403, request=r)
        with self.assertRaises(LaneSuspended):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        line = json.loads(
            (self.state_dir / "audit.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()[-1]
        )
        self.assertEqual(line["lane"], LANE)
        self.assertEqual(line["reason"], "http_403")
        datetime.fromisoformat(line["at"]).astimezone(timezone.utc)


class RepositoryPacketsTests(unittest.TestCase):
    """Packets committed to the repository must parse; none may be approved without its checks."""

    def test_committed_packets_parse(self) -> None:
        from crawl_gateway.packet import load_packet

        packets_dir = ROOT / "systems" / "ai-data" / "crawl-legal-packets"
        files = sorted(packets_dir.glob("*.yaml"))
        self.assertTrue(files, "expected at least one packet")
        for path in files:
            with self.subTest(packet=path.name):
                packet = load_packet(
                    packets_dir, path.stem, today=TODAY, require_approved=False
                )
                self.assertEqual(packet.lane, path.stem)

    def test_ready_statuses_match_coverage_audit(self) -> None:
        from crawl_gateway.packet import READY_PERMISSION_STATUSES
        from data_lake.scraping_coverage import READY_PERMISSION_STATUSES as AUDIT_READY

        self.assertEqual(set(READY_PERMISSION_STATUSES), set(AUDIT_READY))

    def test_no_evasion_knobs_exist(self) -> None:
        """R2/R4: the package has no proxy, user-agent rotation or CAPTCHA-solving code path."""
        source = "\n".join(
            p.read_text(encoding="utf-8").lower()
            for p in (ROOT / "infra" / "scripts" / "crawl_gateway").glob("*.py")
        )
        for forbidden in (
            "proxies=",
            "proxy=",
            "user_agents",
            "rotate",
            "solve_captcha",
            "2captcha",
            "anticaptcha",
        ):
            self.assertNotIn(forbidden, source)


if __name__ == "__main__":
    unittest.main(verbosity=1)
