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
import threading
import time
import unittest
from datetime import date, datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import Any
from collections.abc import Callable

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
        self.robots_headers: dict[str, str] = {}
        self.dns: dict[str, list[str]] = {}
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
            return httpx.Response(
                200, text=self.robots_text or "", headers=self.robots_headers, request=request
            )
        return self.page(request)

    def gateway(self) -> Gateway:
        return Gateway(
            coverage_path=self.coverage_path,
            packets_dir=self.packets,
            state_dir=self.state_dir,
            transport=httpx.MockTransport(self._handler),
            resolver=lambda host: list(self.dns.get(host, ["93.184.216.34"])),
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
        self.assertEqual(self.clock.sleeps, [10.0, 10.0])

    def test_ac5_t2_interval_floor_is_two_seconds(self) -> None:
        packet = _packet()
        packet["limits"]["min_interval_seconds"] = 0.1
        self.write_packet(packet)
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        self.assertEqual(self.clock.sleeps, [2.0, 2.0])

    def test_ac5_max_requests_per_run(self) -> None:
        packet = _packet()
        packet["limits"]["max_requests_per_run"] = 2  # robots.txt + one page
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

    # ---- Codex review 2026-11-29 regressions ----------------------------------------------

    def test_cookies_from_responses_are_never_sent_back(self) -> None:
        self.robots_headers = {"set-cookie": "tracker=robots; Path=/"}
        self.page = lambda r: httpx.Response(200, text="ok", headers={"set-cookie": "s=page; Path=/"}, request=r)
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        for sent in self.requests:
            self.assertNotIn("cookie", sent.headers)
            self.assertNotIn("authorization", sent.headers)

    def test_environment_proxy_is_ignored(self) -> None:
        self.assertFalse(self.gateway().client.trust_env)

    def test_robots_wildcard_and_longest_match(self) -> None:
        self.robots_text = (
            "User-agent: *\n"
            "Disallow: /*?sort=\n"
            "Disallow: /p/\n"
            "Allow: /p/public\n"
            "Disallow: /*.pdf$\n"
        )
        gw = self.gateway()
        cases = {
            "/p/1": False,
            "/p/public-1": True,
            "/list?sort=price": False,
            "/list?page=2": True,
            "/doc/a.pdf": False,
            "/doc/a.pdf.html": True,
        }
        for path, allowed in cases.items():
            with self.subTest(path=path):
                if allowed:
                    gw.fetch(LANE, f"https://{HOST}{path}", tier="T2")
                else:
                    with self.assertRaises(AccessRefused) as ctx:
                        gw.fetch(LANE, f"https://{HOST}{path}", tier="T2")
                    self.assertEqual(ctx.exception.reason, "robots_disallow")

    def test_robots_tie_prefers_allow_and_agent_group_wins(self) -> None:
        self.robots_text = (
            "User-agent: *\nDisallow: /\n\n"
            "User-agent: bookchaowalit-crawler\nDisallow: /p\nAllow: /p\n"
        )
        self.assertEqual(self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2").status_code, 200)

    def test_robots_challenge_or_403_suspends(self) -> None:
        for name, (status, body) in {"r403": (403, ""), "rchallenge": (200, "<div class='h-captcha'>")}.items():
            with self.subTest(case=name):
                self.state_dir = self.base / f"state-{name}"
                self.requests.clear()
                self.robots_status = status if status != 200 else 200
                self.robots_text = body
                if status == 403:
                    self.robots_status = 200
                    original = self._handler

                    def handler(request: httpx.Request, original: Handler = original) -> httpx.Response:
                        if request.url.path == "/robots.txt":
                            self.requests.append(request)
                            return httpx.Response(403, request=request)
                        return original(request)

                    gw = Gateway(
                        coverage_path=self.coverage_path,
                        packets_dir=self.packets,
                        state_dir=self.state_dir,
                        transport=httpx.MockTransport(handler),
                        resolver=lambda host: ["93.184.216.34"],
                        clock=self.clock.time,
                        sleep=self.clock.sleep,
                        today=lambda: TODAY,
                        hmac_key=b"k",
                    )
                else:
                    gw = self.gateway()
                with self.assertRaises(LaneSuspended):
                    gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
                self.assertEqual(self.page_requests(), [])
        self.robots_text = "User-agent: *\nAllow: /\n"

    def test_429_challenge_body_suspends_without_retry(self) -> None:
        self.page = lambda r: httpx.Response(429, text="<script src='/px-captcha.js'>", request=r)
        with self.assertRaises(LaneSuspended) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "challenge_page")
        self.assertEqual(len(self.page_requests()), 1)

    def test_non_default_port_and_userinfo_refused(self) -> None:
        for url, reason in (
            (f"https://{HOST}:8443/p/1", "port_not_allowed"),
            (f"https://user:pw@{HOST}/p/1", "userinfo_not_allowed"),
        ):
            with self.subTest(url=url):
                with self.assertRaises(AccessRefused) as ctx:
                    self.gateway().fetch(LANE, url, tier="T2")
                self.assertEqual(ctx.exception.reason, reason)
        self.assertEqual(self.requests, [])

    def test_private_destination_refused(self) -> None:
        for addresses in (["127.0.0.1"], ["10.0.0.5"], ["93.184.216.34", "192.168.1.2"], ["::1"]):
            with self.subTest(addresses=addresses):
                self.dns[HOST] = addresses
                with self.assertRaises(AccessRefused) as ctx:
                    self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
                self.assertEqual(ctx.exception.reason, "destination_not_public")
        self.assertEqual(self.requests, [])

    def test_robots_failure_is_remembered_for_the_run(self) -> None:
        self.robots_status = 503
        gw = self.gateway()
        for path in ("/p/1", "/p/2"):
            with self.assertRaises(AccessRefused):
                gw.fetch(LANE, f"https://{HOST}{path}", tier="T2")
        self.robots_status = 200
        with self.assertRaises(AccessRefused):
            gw.fetch(LANE, f"https://{HOST}/p/3", tier="T2")
        robots_calls = [r for r in self.requests if r.url.path == "/robots.txt"]
        self.assertEqual(len(robots_calls), 1)
        self.assertEqual(self.page_requests(), [])

    def test_robots_request_counts_toward_cap(self) -> None:
        packet = _packet()
        packet["limits"]["max_requests_per_run"] = 1
        self.write_packet(packet)
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "run_request_cap")
        self.assertEqual(len(self.requests), 1)

    def test_retry_after_http_date(self) -> None:
        when = datetime.fromtimestamp(self.clock.now + 300, tz=timezone.utc)
        calls = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(429, headers={"retry-after": format_datetime(when, usegmt=True)}, request=request)
            return _ok_page(request)

        self.page = handler
        self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertTrue(any(295 <= s <= 300 for s in self.clock.sleeps), self.clock.sleeps)  # absolute date minus throttle time

    def test_retry_after_beyond_ceiling_suspends(self) -> None:
        self.page = lambda r: httpx.Response(429, headers={"retry-after": "7200"}, request=r)
        with self.assertRaises(LaneSuspended) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "retry_after_too_long")

    def test_denylist_during_backoff_stops_retry(self) -> None:
        gw = self.gateway()

        def sleeping(seconds: float) -> None:
            self.clock.sleep(seconds)
            if seconds >= 60:
                gw.denylist_host(HOST, actor="owner", note="takedown")

        gw.sleep = sleeping
        self.page = lambda r: httpx.Response(429, headers={"retry-after": "60"}, request=r)
        with self.assertRaises(AccessRefused) as ctx:
            gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "host_denylisted")
        self.assertEqual(len(self.page_requests()), 1)

    def test_cache_key_varies_by_language_and_repeated_params(self) -> None:
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2", headers={"Accept-Language": "th"})
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2", headers={"Accept-Language": "en"})
        gw.fetch(LANE, f"https://{HOST}/p/1?c=1&c=2", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/1?c=2&c=1", tier="T2")
        self.assertEqual(len(self.page_requests()), 4)

    def test_expired_cache_is_deleted_and_swept(self) -> None:
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        cache_dir = self.state_dir / "cache"
        self.assertEqual(len(list(cache_dir.glob("*.json"))), 2)
        self.clock.now += 21 * 3600
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")  # expired entry replaced
        self.assertEqual(gw.sweep_cache(max_age_hours=20), 1)  # /p/2 swept without a refetch
        self.assertEqual(len(list(cache_dir.glob("*.json"))), 1)

    def test_unknown_or_extra_failing_check_invalidates(self) -> None:
        packet = _packet()
        packet["checks"]["lane_specific_review"] = {"result": "pass"}
        self.write_packet(packet)
        with self.assertRaises(PacketInvalid) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertTrue(ctx.exception.reason.startswith("check_unknown"))

    def test_bad_limits_invalidate(self) -> None:
        nan = _packet()
        nan["limits"]["min_interval_seconds"] = float("nan")
        listed = _packet(limits=[1, 2])
        negative = _packet()
        negative["limits"]["cache_ttl_hours"] = -1
        for name, payload in {"nan": nan, "list": listed, "negative": negative}.items():
            with self.subTest(case=name):
                self.write_packet(payload)
                with self.assertRaises(PacketInvalid):
                    self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(self.requests, [])

    def test_assets_refused_unless_packet_allows(self) -> None:
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/static/app.JS", tier="T2")
        self.assertEqual(ctx.exception.reason, "asset_not_allowed")
        self.assertEqual(self.requests, [])
        self.write_packet(_packet(allow_assets=True))
        self.assertEqual(self.gateway().fetch(LANE, f"https://{HOST}/img/a.png", tier="T2").status_code, 200)

    def test_dependency_loggers_do_not_print_queries(self) -> None:
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        root = logging.getLogger()
        old_level = root.level
        root.addHandler(handler)
        root.setLevel(logging.DEBUG)
        try:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1?q=SECRET-QUERY", tier="T2")
        finally:
            root.removeHandler(handler)
            root.setLevel(old_level)
        self.assertNotIn("SECRET-QUERY", stream.getvalue())

    def test_concurrent_fetches_respect_cap_and_interval(self) -> None:
        packet = _packet()
        packet["limits"]["max_requests_per_run"] = 4  # robots + 3 pages
        self.write_packet(packet)
        gw = self.gateway()
        outcomes: list[str] = []

        def worker(i: int) -> None:
            try:
                gw.fetch(LANE, f"https://{HOST}/p/{i}", tier="T2")
                outcomes.append("ok")
            except AccessRefused as refusal:
                outcomes.append(refusal.reason)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(outcomes.count("ok"), 3)
        self.assertEqual(outcomes.count("run_request_cap"), 5)
        self.assertEqual(len(self.requests), 4)

    # ---- Codex review round 2 + security review 2026-11-29 ---------------------------------

    def test_robots_checked_on_normalised_target(self) -> None:
        self.robots_text = "User-agent: *\nDisallow: /private/\n"
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/public/../private/x", tier="T2")
        self.assertEqual(ctx.exception.reason, "robots_disallow")
        self.assertEqual(self.page_requests(), [])

    def test_robots_percent_encoding_is_canonical(self) -> None:
        self.robots_text = "User-agent: *\nDisallow: /*?q=A\nDisallow: /%7Euser\nAllow: /a%2Ab\n"
        gw = self.gateway()
        for path in ("/s?q=%41", "/~user/page"):
            with self.subTest(path=path):
                with self.assertRaises(AccessRefused):
                    gw.fetch(LANE, f"https://{HOST}{path}", tier="T2")
        # an encoded %2A in a rule is a literal "*", never a wildcard
        self.assertTrue(gw.fetch(LANE, f"https://{HOST}/a%2Ab", tier="T2").status_code == 200)

    def test_robots_matcher_is_linear_on_hostile_patterns(self) -> None:
        from crawl_gateway.robots import Robots, glob_match

        hostile = "/" + "*a" * 2000 + "b$"
        started = time.perf_counter()
        self.assertFalse(glob_match(hostile, "/" + "a" * 5000))
        robots = Robots("User-agent: *\n" + f"Disallow: {hostile}\n" * 3000, "bookchaowalit-crawler")
        robots.can_fetch("/" + "a" * 5000)
        self.assertLess(time.perf_counter() - started, 5.0)
        self.assertTrue(robots.too_large)

    def test_oversized_robots_fails_closed(self) -> None:
        for name, text in {
            "rules": "User-agent: *\n" + "Disallow: /x\n" * 2500,
            "bytes": "User-agent: *\nAllow: /\n#" + "z" * (600 * 1024),
        }.items():
            with self.subTest(case=name):
                self.robots_text = text
                with self.assertRaises(AccessRefused) as ctx:
                    self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
                self.assertEqual(ctx.exception.reason, "robots_too_large")
        self.assertEqual(self.page_requests(), [])

    def test_other_agents_rules_do_not_count_toward_cap(self) -> None:
        self.robots_text = "User-agent: otherbot\n" + "Disallow: /x\n" * 5000 + "\nUser-agent: *\nDisallow: /p/\n"
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "robots_disallow")

    def test_robots_rule_with_unencoded_ascii_matches_sent_target(self) -> None:
        self.robots_text = 'User-agent: *\nDisallow: /a b\nDisallow: /q"x\n'
        gw = self.gateway()
        for path in ("/a%20b", '/q%22x/1'):
            with self.subTest(path=path):
                with self.assertRaises(AccessRefused) as ctx:
                    gw.fetch(LANE, f"https://{HOST}{path}", tier="T2")
                self.assertEqual(ctx.exception.reason, "robots_disallow")

    def test_glob_match_semantics(self) -> None:
        from crawl_gateway.robots import glob_match

        cases = [
            ("/p", "/p/1", True), ("/p$", "/p", True), ("/p$", "/p/1", False),
            ("/*.pdf$", "/a/b.pdf", True), ("/*.pdf$", "/a/b.pdf?x", False),
            ("/a*b*c", "/aXXbYYc/z", True), ("/a*b*c", "/aXXc", False), ("*", "/", True),
        ]
        for pattern, text, expected in cases:
            with self.subTest(pattern=pattern, text=text):
                self.assertEqual(glob_match(pattern, text), expected)

    def test_infinite_crawl_delay_is_ignored(self) -> None:
        self.robots_text = "User-agent: *\nCrawl-delay: inf\nAllow: /\n"
        self.assertEqual(self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2").status_code, 200)

    def test_huge_crawl_delay_refuses(self) -> None:
        self.robots_text = "User-agent: *\nCrawl-delay: 99999\nAllow: /\n"
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "crawl_delay_too_long")

    def test_denylist_during_throttle_wait_stops_request(self) -> None:
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")

        def sleeping(seconds: float) -> None:
            self.clock.sleep(seconds)
            gw.denylist_host(HOST, actor="owner", note="takedown")

        gw.sleep = sleeping
        before = len(self.page_requests())
        with self.assertRaises(AccessRefused) as ctx:
            gw.fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        self.assertEqual(ctx.exception.reason, "host_denylisted")
        self.assertEqual(len(self.page_requests()), before)

    def test_relative_login_redirect_suspends(self) -> None:
        for location in ("login", "../account/login?next=1", "/signin"):
            with self.subTest(location=location):
                self.state_dir = self.base / f"state-rel-{abs(hash(location))}"
                self.page = lambda r, loc=location: httpx.Response(302, headers={"location": loc}, request=r)
                with self.assertRaises(LaneSuspended) as ctx:
                    self.gateway().fetch(LANE, f"https://{HOST}/shop/p/1", tier="T2")
                self.assertEqual(ctx.exception.reason, "login_redirect")

    def test_robots_429_counts_toward_lane_429s(self) -> None:
        other = "second.example.co.th"
        self.write_packet(_packet(allowed_hosts=[HOST, other]))
        self.robots_status = 200

        def handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            if request.url.path == "/robots.txt":
                return httpx.Response(429, request=request)
            return _ok_page(request)

        gw = Gateway(
            coverage_path=self.coverage_path,
            packets_dir=self.packets,
            state_dir=self.state_dir,
            transport=httpx.MockTransport(handler),
            resolver=lambda host: ["93.184.216.34"],
            clock=self.clock.time,
            sleep=self.clock.sleep,
            today=lambda: TODAY,
            hmac_key=b"k",
        )
        with self.assertRaises(AccessRefused):
            gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        with self.assertRaises(LaneSuspended) as ctx:
            gw.fetch(LANE, f"https://{other}/p/1", tier="T2")
        self.assertEqual(ctx.exception.reason, "http_429_repeated")

    def test_retry_uses_latest_packet_interval(self) -> None:
        calls = {"n": 0}
        gw = self.gateway()

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            if calls["n"] == 1:
                packet = _packet()
                packet["limits"]["min_interval_seconds"] = 500
                self.write_packet(packet)
                return httpx.Response(429, headers={"retry-after": "60"}, request=request)
            return _ok_page(request)

        self.page = handler
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertIn(60.0, self.clock.sleeps)
        self.assertTrue(any(430 <= s <= 441 for s in self.clock.sleeps), self.clock.sleeps)

    def test_cache_key_varies_by_accept_and_raw_query_bytes(self) -> None:
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2", headers={"Accept": "text/html"})
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2", headers={"Accept": "application/json"})
        gw.fetch(LANE, f"https://{HOST}/p/1?q=%A4%A1", tier="T2")
        gw.fetch(LANE, f"https://{HOST}/p/1?q=%A4%A2", tier="T2")
        self.assertEqual(len(self.page_requests()), 4)

    def test_approval_date_and_review_window(self) -> None:
        bad_date = _packet()
        bad_date["approval"]["approved_at"] = "soon"
        too_far = _packet(review_by="2027-12-31")
        future = _packet()
        future["approval"]["approved_at"] = "2026-12-31"
        for name, payload in {"bad_date": bad_date, "too_far": too_far, "future": future}.items():
            with self.subTest(case=name):
                self.write_packet(payload)
                with self.assertRaises(PacketInvalid):
                    self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        self.assertEqual(self.requests, [])

    def test_encoded_asset_extension_is_refused(self) -> None:
        with self.assertRaises(AccessRefused) as ctx:
            self.gateway().fetch(LANE, f"https://{HOST}/img/a.%70ng", tier="T2")
        self.assertEqual(ctx.exception.reason, "asset_not_allowed")

    def test_cache_survives_concurrent_sweep(self) -> None:
        gw = self.gateway()
        gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        for path in (self.state_dir / "cache").glob("*.json"):
            path.unlink()
        self.assertFalse(gw.fetch(LANE, f"https://{HOST}/p/1", tier="T2").cache_hit)

    def test_refusal_of_already_suspended_lane_is_audited(self) -> None:
        self.page = lambda r: httpx.Response(403, request=r)
        with self.assertRaises(LaneSuspended):
            self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        with self.assertRaises(LaneSuspended):
            self.gateway().fetch(LANE, f"https://{HOST}/p/2", tier="T2")
        events = [json.loads(x)["event"] for x in (self.state_dir / "audit.jsonl").read_text().splitlines()]
        self.assertEqual(events.count("lane.suspended"), 1)
        self.assertEqual(events.count("fetch.refused"), 1)

    def test_connection_pinned_to_vetted_address(self) -> None:
        self.dns[HOST] = ["93.184.216.34"]
        self.gateway().fetch(LANE, f"https://{HOST}/p/1", tier="T2")
        for sent in self.requests:
            self.assertEqual(sent.url.host, "93.184.216.34")
            self.assertEqual(sent.headers["host"], HOST)
            self.assertEqual(sent.extensions.get("sni_hostname"), HOST)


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
            for p in (ROOT / "infra" / "scripts" / "crawl_gateway").rglob("*.py")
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
