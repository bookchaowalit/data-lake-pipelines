#!/usr/bin/env python3
"""Tests for the T1 path (Gateway.call_api) and the Shopee Affiliate adapter. No network."""

from __future__ import annotations

import hashlib
import io
import json
import logging
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from typing import Any, Callable

import httpx
import yaml

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from crawl_gateway import AccessRefused, Gateway, LaneSuspended, PacketInvalid  # noqa: E402
from crawl_gateway.adapters import shopee_affiliate as sa  # noqa: E402
from crawl_gateway.packet import REQUIRED_CHECKS  # noqa: E402

LANE = sa.LANE
HOST = "open-api.affiliate.shopee.co.th"
TODAY = date(2026, 11, 29)
CREDS = sa.Credentials("APPID-123", "SECRET-XYZ")


def _packet(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema_version": "solo-empire.crawl-legal-packet.v1",
        "lane": LANE,
        "coverage_product": "marketplace",
        "tier": "T1",
        "status": "approved",
        "version": 2,
        "review_by": "2027-05-29",
        "allowed_hosts": [HOST],
        "limits": {"min_interval_seconds": 2, "max_requests_per_run": 50, "daily_call_quota": 10, "cache_ttl_hours": 20},
        "fields_allowed": list(sa.to_record({}, "x").keys()),
        "personal_fields_kept": [],
        "checks": {name: {"result": "pass"} for name in REQUIRED_CHECKS},
        "approval": {"approved_by": "owner", "approved_at": "2026-11-29"},
    }
    payload.update(overrides)
    return payload


def _node(i: int) -> dict[str, Any]:
    return {
        "itemId": 1000 + i,
        "productName": f"Watch {i} captcha edition",
        "priceMin": "1990",
        "priceMax": "2490.5",
        "priceDiscountRate": 20,
        "sales": 15,
        "ratingStar": "4.8",
        "shopId": 77,
        "shopName": "Somchai Watches",
        "productLink": f"https://shopee.co.th/product/77/{1000 + i}",
    }


def _page(nodes: list[dict[str, Any]], has_next: bool) -> dict[str, Any]:
    return {"data": {"productOfferV2": {"nodes": nodes, "pageInfo": {"page": 1, "limit": 50, "hasNextPage": has_next}}}}


class FakeClock:
    def __init__(self) -> None:
        self.now = 1_764_400_000.0
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class T1Tests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        base = Path(self._tmp.name)
        self.packets = base / "packets"
        self.packets.mkdir()
        self.coverage = base / "coverage.yaml"
        self.coverage.write_text(
            yaml.safe_dump({"products": [{"id": "marketplace", "permission": {"status": "bounded"}}]}),
            encoding="utf-8",
        )
        self.state_dir = base / "state"
        self.write_packet(_packet())
        self.clock = FakeClock()
        self.requests: list[httpx.Request] = []
        self.responses: list[Callable[[httpx.Request], httpx.Response]] = []

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def write_packet(self, payload: dict[str, Any]) -> None:
        (self.packets / f"{LANE}.yaml").write_text(yaml.safe_dump(payload), encoding="utf-8")

    def respond(self, *makers: Callable[[httpx.Request], httpx.Response]) -> None:
        self.responses.extend(makers)

    def _handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        maker = self.responses.pop(0) if self.responses else (lambda r: httpx.Response(200, json=_page([], False), request=r))
        return maker(request)

    def gateway(self) -> Gateway:
        return Gateway(
            coverage_path=self.coverage,
            packets_dir=self.packets,
            state_dir=self.state_dir,
            transport=httpx.MockTransport(self._handler),
            resolver=lambda host: ["8.8.8.8"],
            clock=self.clock.time,
            sleep=self.clock.sleep,
            today=lambda: TODAY,
            hmac_key=b"k",
        )

    def client(self) -> sa.ShopeeAffiliateClient:
        return sa.ShopeeAffiliateClient(self.gateway(), CREDS)

    @staticmethod
    def ok(nodes: list[dict[str, Any]], has_next: bool = False) -> Callable[[httpx.Request], httpx.Response]:
        return lambda r: httpx.Response(200, json=_page(nodes, has_next), request=r)

    # ---- signing -----------------------------------------------------------------------------

    def test_signature_formula_and_header(self) -> None:
        payload = b'{"query":"q"}'
        expected = hashlib.sha256(b"APPID-123" + b"1700000000" + payload + b"SECRET-XYZ").hexdigest()
        self.assertEqual(sa.signature("APPID-123", 1700000000, payload, "SECRET-XYZ"), expected)
        self.assertEqual(
            sa.authorization(CREDS, payload, 1700000000),
            f"SHA256 Credential=APPID-123, Timestamp=1700000000, Signature={expected}",
        )

    def test_request_is_signed_over_the_exact_body_sent(self) -> None:
        self.respond(self.ok([_node(1)]))
        self.client().search("watch")
        sent = self.requests[0]
        self.assertEqual(sent.method, "POST")
        auth = sent.headers["authorization"]
        ts = int(auth.split("Timestamp=")[1].split(",")[0])
        self.assertEqual(auth, sa.authorization(CREDS, sent.content, ts))
        body = json.loads(sent.content)
        self.assertEqual(body["variables"], {"keyword": "watch", "page": 1, "limit": 50})
        self.assertIn("productOfferV2", body["query"])

    def test_timestamp_is_taken_after_the_throttle_wait(self) -> None:
        self.respond(self.ok([_node(1)], True), self.ok([_node(2)], False))
        self.client().search("watch")
        t1 = int(self.requests[0].headers["authorization"].split("Timestamp=")[1].split(",")[0])
        t2 = int(self.requests[1].headers["authorization"].split("Timestamp=")[1].split(",")[0])
        self.assertEqual(self.clock.sleeps, [2.0])
        self.assertEqual(t2 - t1, 2)

    def test_transport_rules_hold_for_t1(self) -> None:
        self.respond(lambda r: httpx.Response(200, json=_page([_node(1)], False), headers={"set-cookie": "s=1"}, request=r))
        self.client().search("watch")
        self.client().search("other")
        for sent in self.requests:
            self.assertNotIn("cookie", sent.headers)
            self.assertEqual(sent.url.host, "8.8.8.8")
            self.assertEqual(sent.headers["host"], HOST)
            self.assertEqual(sent.extensions.get("sni_hostname"), HOST)
            self.assertTrue(sent.headers["user-agent"].startswith("bookchaowalit-crawler/"))

    # ---- mapping and minimisation ------------------------------------------------------------

    def test_records_are_mapped_and_minimised(self) -> None:
        self.respond(self.ok([_node(1)]))
        records = self.client().search("watch")
        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(rec["offer_id"], "1001")
        self.assertEqual(rec["price"], "1990.00")
        self.assertEqual(rec["price_max"], "2490.50")
        self.assertEqual(rec["rating"], "4.80")
        self.assertEqual(rec["discount_pct"], 20)
        self.assertEqual(rec["currency"], "THB")
        self.assertNotIn("shopName", json.dumps(rec))
        self.assertNotIn("Somchai", json.dumps(rec))

    def test_pagination_stops_at_last_page_and_cap(self) -> None:
        self.respond(self.ok([_node(1)], True), self.ok([_node(2)], False))
        self.assertEqual(len(self.client().search("watch")), 2)
        self.requests.clear()
        self.respond(*[self.ok([_node(i)], True) for i in range(10)])
        self.assertEqual(len(self.client().search("many", max_pages=99)), sa.MAX_PAGES)
        self.assertEqual(len(self.requests), sa.MAX_PAGES)

    def test_product_title_with_challenge_word_is_not_a_block(self) -> None:
        self.respond(self.ok([_node(1)]))
        self.assertEqual(len(self.client().search("watch")), 1)

    # ---- gates -------------------------------------------------------------------------------

    def test_draft_packet_or_unapproved_coverage_sends_nothing(self) -> None:
        self.write_packet(_packet(status="draft"))
        with self.assertRaises(PacketInvalid):
            self.client().search("watch")
        self.write_packet(_packet())
        self.coverage.write_text(
            yaml.safe_dump({"products": [{"id": "marketplace", "permission": {"status": "conditional"}}]}),
            encoding="utf-8",
        )
        with self.assertRaises(Exception) as ctx:
            self.client().search("watch")
        self.assertEqual(type(ctx.exception).__name__, "PermissionDenied")
        self.assertEqual(self.requests, [])

    def test_t2_packet_cannot_be_used_for_api_calls(self) -> None:
        self.write_packet(_packet(tier="T2"))
        with self.assertRaises(PacketInvalid):
            self.client().search("watch")
        self.assertEqual(self.requests, [])

    def test_packet_without_quota_is_refused(self) -> None:
        packet = _packet()
        packet["limits"]["daily_call_quota"] = 0
        self.write_packet(packet)
        with self.assertRaises(PacketInvalid) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "packet_no_quota")

    def test_daily_quota_survives_new_gateway_and_resets_next_day(self) -> None:
        packet = _packet()
        packet["limits"]["daily_call_quota"] = 2
        self.write_packet(packet)
        self.client().search("a")
        self.client().search("b")
        with self.assertRaises(AccessRefused) as ctx:
            self.client().search("c")
        self.assertEqual(ctx.exception.reason, "daily_quota_reached")
        self.assertEqual(len(self.requests), 2)
        gw = self.gateway()
        gw.today = lambda: date(2026, 11, 30)
        sa.ShopeeAffiliateClient(gw, CREDS).search("c")
        self.assertEqual(len(self.requests), 3)

    def test_cache_hit_sends_nothing_and_spends_no_quota(self) -> None:
        self.respond(self.ok([_node(1)]))
        first = self.client().search("watch")
        second = self.client().search("watch")
        self.assertEqual(first, second)
        self.assertEqual(len(self.requests), 1)

    # ---- stop rules --------------------------------------------------------------------------

    def test_401_suspends_lane(self) -> None:
        self.respond(lambda r: httpx.Response(401, request=r))
        with self.assertRaises(LaneSuspended):
            self.client().search("watch")
        with self.assertRaises(LaneSuspended):
            self.client().search("other")
        self.assertEqual(len(self.requests), 1)

    def test_429_retries_once_then_suspends(self) -> None:
        self.respond(
            lambda r: httpx.Response(429, headers={"retry-after": "90"}, request=r),
            self.ok([_node(1)]),
        )
        self.assertEqual(len(self.client().search("watch")), 1)
        self.assertIn(90.0, self.clock.sleeps)
        self.requests.clear()
        self.respond(*[lambda r: httpx.Response(429, request=r)] * 3)
        with self.assertRaises(LaneSuspended):
            self.client().search("other")

    @staticmethod
    def err(code: int) -> Callable[[httpx.Request], httpx.Response]:
        return lambda r: httpx.Response(200, json={"errors": [{"message": "x", "extensions": {"code": code}}]}, request=r)

    def test_graphql_auth_error_suspends_lane(self) -> None:
        self.respond(self.err(10020))
        with self.assertRaises(LaneSuspended) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "api_auth_error")
        with self.assertRaises(LaneSuspended):
            self.client().search("other")
        self.assertEqual(len(self.requests), 1)

    def test_graphql_rate_limit_backs_off_then_suspends(self) -> None:
        self.respond(self.err(10030), self.ok([_node(1)]))
        self.assertEqual(len(self.client().search("watch")), 1)
        self.assertIn(60.0, self.clock.sleeps)
        self.respond(self.err(10030), self.err(10030))
        with self.assertRaises(LaneSuspended) as ctx:
            self.client().search("other")
        self.assertEqual(ctx.exception.reason, "http_429_repeated")

    def test_other_graphql_error_is_refused_and_not_cached(self) -> None:
        self.respond(self.err(11001), self.ok([_node(1)]))
        with self.assertRaises(AccessRefused) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "api_error:11001")
        self.assertEqual(len(self.client().search("watch")), 1)  # not served from cache
        self.assertEqual(len(self.requests), 2)

    def test_unexpected_shape_is_refused_not_empty(self) -> None:
        self.respond(lambda r: httpx.Response(200, json={"data": {}}, request=r))
        with self.assertRaises(AccessRefused) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "api_bad_shape")

    def test_cache_holds_only_minimised_records(self) -> None:
        self.respond(self.ok([_node(1)]))
        self.client().search("watch")
        cached = "".join(p.read_text(encoding="utf-8") for p in (self.state_dir / "cache").glob("*.json"))
        self.assertIn("1990.00", cached)
        for raw in ("shopName", "Somchai", "productName", "priceMin"):
            self.assertNotIn(raw, cached)

    def test_cache_hit_keeps_original_captured_at(self) -> None:
        self.respond(self.ok([_node(1)]))
        first = self.client().search("watch")
        self.clock.now += 3600
        second = self.client().search("watch")
        self.assertEqual(first[0]["captured_at"], second[0]["captured_at"])

    def test_quota_is_charged_on_the_day_the_request_leaves(self) -> None:
        packet = _packet()
        packet["limits"]["daily_call_quota"] = 2
        packet["limits"]["min_interval_seconds"] = 100
        self.write_packet(packet)
        gw = self.gateway()
        day = {"d": date(2026, 11, 29)}
        gw.today = lambda: day["d"]
        original_sleep = gw.sleep

        def sleep_over_midnight(seconds: float) -> None:
            original_sleep(seconds)
            day["d"] = date(2026, 11, 30)

        client = sa.ShopeeAffiliateClient(gw, CREDS)
        client.search("a")  # day 29, call 1
        gw.sleep = sleep_over_midnight
        client.search("b")  # waits 100 s, leaves on day 30: call 1 of day 30
        client.search("c")  # day 30, call 2
        with self.assertRaises(AccessRefused) as ctx:
            client.search("d")
        self.assertEqual(ctx.exception.reason, "daily_quota_reached")
        quota = json.loads((self.state_dir / "quota.json").read_text(encoding="utf-8"))
        self.assertEqual(quota[LANE], {"2026-11-30": 2})

    def test_one_client_per_host_name(self) -> None:
        gw = self.gateway()
        self.assertIsNot(gw._client_for("a.example"), gw._client_for("b.example"))
        self.assertIs(gw._client_for("a.example"), gw._client_for("a.example"))
        self.assertFalse(gw._client_for("a.example").trust_env)

    def test_bad_json_is_refused(self) -> None:
        self.respond(lambda r: httpx.Response(200, text="<html>oops</html>", request=r))
        with self.assertRaises(AccessRefused) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "api_bad_json")

    # ---- secrets -----------------------------------------------------------------------------

    def test_credentials_from_env_and_repr(self) -> None:
        with self.assertRaises(AccessRefused) as ctx:
            sa.Credentials.from_env({})
        self.assertEqual(ctx.exception.reason, "credentials_missing")
        creds = sa.Credentials.from_env({"SHOPEE_AFFILIATE_APP_ID": "A", "SHOPEE_AFFILIATE_SECRET": "S"})
        self.assertNotIn("S", repr(creds).replace("Credentials", "").replace("secret", ""))

    def test_logs_and_audit_never_carry_credentials(self) -> None:
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        root = logging.getLogger()
        old = root.level
        root.addHandler(handler)
        root.setLevel(logging.DEBUG)
        try:
            self.respond(self.ok([_node(1)]), lambda r: httpx.Response(401, request=r))
            self.client().search("watch")
            with self.assertRaises(LaneSuspended):
                self.client().search("other")
        finally:
            root.removeHandler(handler)
            root.setLevel(old)
        audit = (self.state_dir / "audit.jsonl").read_text(encoding="utf-8")
        for text in (stream.getvalue(), audit):
            for secret in ("SECRET-XYZ", "APPID-123", "Signature="):
                self.assertNotIn(secret, text)

    # ---- Codex review round 2 (T1) -----------------------------------------------------------

    def test_packet_revoked_during_throttle_wait_stops_call(self) -> None:
        gw = self.gateway()
        client = sa.ShopeeAffiliateClient(gw, CREDS)
        self.respond(self.ok([_node(1)]))
        client.search("a")

        def sleeping(seconds: float) -> None:
            self.clock.sleep(seconds)
            self.write_packet(_packet(status="revoked"))

        gw.sleep = sleeping
        with self.assertRaises(PacketInvalid):
            client.search("b")
        self.assertEqual(len(self.requests), 1)

    def test_new_packet_version_does_not_reuse_cache(self) -> None:
        self.respond(self.ok([_node(1)]), self.ok([_node(1)]))
        self.client().search("watch")
        packet = _packet(version=3)
        packet["fields_allowed"] = [f for f in packet["fields_allowed"] if f != "sold_count"]
        self.write_packet(packet)
        records = self.client().search("watch")
        self.assertEqual(len(self.requests), 2)
        self.assertNotIn("sold_count", records[0])

    def test_html_challenge_with_200_suspends(self) -> None:
        self.respond(lambda r: httpx.Response(200, text="<div class='g-recaptcha'></div>", request=r))
        with self.assertRaises(LaneSuspended) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "challenge_page")

    def test_malformed_nodes_or_page_info_are_refused(self) -> None:
        cases = {
            "empty_node": {"data": {"productOfferV2": {"nodes": [{}], "pageInfo": {"hasNextPage": False}}}},
            "page_info_str": {"data": {"productOfferV2": {"nodes": [_node(1)], "pageInfo": "x"}}},
            "no_page_info": {"data": {"productOfferV2": {"nodes": [_node(1)]}}},
        }
        for name, body in cases.items():
            with self.subTest(case=name):
                self.respond(lambda r, b=body: httpx.Response(200, json=b, request=r))
                with self.assertRaises(AccessRefused) as ctx:
                    sa.ShopeeAffiliateClient(self.gateway(), CREDS).search(f"k-{name}")
                self.assertEqual(ctx.exception.reason, "api_bad_shape")

    def test_interval_counts_from_when_the_request_leaves(self) -> None:
        gw = self.gateway()
        client = sa.ShopeeAffiliateClient(gw, CREDS)
        original = client._sign

        def slow_sign(payload: bytes) -> dict[str, str]:
            self.clock.now += 5  # e.g. a slow quota lock before the request leaves
            return original(payload)

        client._sign = slow_sign  # type: ignore[method-assign]
        self.respond(self.ok([_node(1)], True), self.ok([_node(2)], False))
        client.search("watch")
        self.assertEqual(self.clock.sleeps, [2.0])  # measured from the send, not from before signing


    # ---- Codex review round 3 (T1) -----------------------------------------------------------

    def test_challenge_page_with_429_or_503_suspends_without_retry(self) -> None:
        for status in (429, 503):
            with self.subTest(status=status):
                self.state_dir = Path(self._tmp.name) / f"state-{status}"
                self.requests.clear()
                self.respond(lambda r, c=status: httpx.Response(c, text="<div class='h-captcha'>", request=r))
                with self.assertRaises(LaneSuspended) as ctx:
                    self.client().search("watch")
                self.assertEqual(ctx.exception.reason, "challenge_page")
                self.assertEqual(len(self.requests), 1)

    def test_run_cap_lowered_during_wait_applies(self) -> None:
        gw = self.gateway()
        client = sa.ShopeeAffiliateClient(gw, CREDS)
        self.respond(self.ok([_node(1)]))
        client.search("a")

        def sleeping(seconds: float) -> None:
            self.clock.sleep(seconds)
            packet = _packet()
            packet["limits"]["max_requests_per_run"] = 1
            self.write_packet(packet)

        gw.sleep = sleeping
        with self.assertRaises(AccessRefused) as ctx:
            client.search("b")
        self.assertEqual(ctx.exception.reason, "run_request_cap")
        self.assertEqual(len(self.requests), 1)

    def test_nested_values_in_known_fields_are_refused(self) -> None:
        node = _node(1)
        node["productName"] = {"name": "x", "seller": {"phone": "0812345678"}}
        self.respond(lambda r: httpx.Response(200, json=_page([node], False), request=r))
        with self.assertRaises(AccessRefused) as ctx:
            self.client().search("watch")
        self.assertEqual(ctx.exception.reason, "api_bad_shape")
        self.assertEqual(list((self.state_dir / "cache").glob("*.json")), [])

    def test_cache_is_scoped_to_the_affiliate_account(self) -> None:
        self.respond(self.ok([_node(1)]), self.ok([_node(2)]))
        self.client().search("watch")
        other = sa.ShopeeAffiliateClient(self.gateway(), sa.Credentials("OTHER-APP", "S2"))
        records = other.search("watch")
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(records[0]["offer_id"], "1002")

    def test_malformed_errors_do_not_crash(self) -> None:
        cases = {"number": 7, "dict": {"x": 1}}
        for name, errors in cases.items():
            with self.subTest(case=name):
                self.respond(lambda r, e=errors: httpx.Response(200, json={"errors": e}, request=r))
                with self.assertRaises(AccessRefused) as ctx:
                    sa.ShopeeAffiliateClient(self.gateway(), CREDS).search(f"k-{name}")
                self.assertEqual(ctx.exception.reason, "api_bad_shape")
        self.respond(lambda r: httpx.Response(200, json={"errors": [{"extensions": {"code": "\u00b2"}}]}, request=r))
        with self.assertRaises(AccessRefused) as ctx:
            sa.ShopeeAffiliateClient(self.gateway(), CREDS).search("k-sup")
        self.assertEqual(ctx.exception.reason, "api_error:0")



class RunnerTests(unittest.TestCase):
    def test_runner_refuses_cleanly_without_credentials_or_approval(self) -> None:
        import os
        import subprocess

        with tempfile.TemporaryDirectory() as tmp:
            env = {k: v for k, v in os.environ.items() if not k.startswith("SHOPEE_")}
            env["CRAWL_STATE_DIR"] = tmp
            proc = subprocess.run(
                [sys.executable, str(ROOT / "infra/scripts/crawl_gateway/run_marketplace_prices.py"),
                 "--keyword", "watch", "--out", str(Path(tmp) / "out.jsonl")],
                capture_output=True, text=True, env=env, timeout=60,
            )
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertIn("refused:", proc.stdout)
        self.assertNotIn("Traceback", proc.stderr)

    def test_refused_run_keeps_previous_output(self) -> None:
        import os
        import subprocess

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out.jsonl"
            out.write_text('{"previous": true}\n', encoding="utf-8")
            env = {k: v for k, v in os.environ.items() if not k.startswith("SHOPEE_")}
            env.update({"CRAWL_STATE_DIR": tmp, "SHOPEE_AFFILIATE_APP_ID": "a", "SHOPEE_AFFILIATE_SECRET": "b"})
            proc = subprocess.run(
                [sys.executable, str(ROOT / "infra/scripts/crawl_gateway/run_marketplace_prices.py"),
                 "--keyword", "watch", "--out", str(out)],
                capture_output=True, text=True, env=env, timeout=60,
            )
            self.assertEqual(proc.returncode, 2, proc.stderr)
            self.assertEqual(out.read_text(encoding="utf-8"), '{"previous": true}\n')


class RepositoryT1PacketTests(unittest.TestCase):
    def test_repo_packet_is_draft_t1_with_quota(self) -> None:
        from crawl_gateway.packet import load_packet

        packet = load_packet(ROOT / "systems" / "ai-data" / "crawl-legal-packets", LANE, today=TODAY, require_approved=False)
        self.assertEqual(packet.tier, "T1")
        self.assertEqual(packet.status, "draft")
        self.assertIn(HOST, packet.allowed_hosts)
        self.assertGreater(packet.daily_call_quota, 0)
        self.assertEqual(set(packet.fields_allowed), set(sa.to_record({}, "x").keys()))
        # ADR-0017 D-3 option A: T1 bodies kept raw for 30 days under the lane prefix.
        self.assertTrue(packet.keep_raw)
        self.assertEqual(packet.raw_prefix, f"landing/raw/crawl/{LANE}/")


def _raw(**overrides: Any) -> dict[str, Any]:
    block: dict[str, Any] = {
        "keep_raw": True,
        "prefix": f"landing/raw/crawl/{LANE}/",
        "expire_days": 30,
        "lifecycle_rule": "raw-crawl-30d",
    }
    block.update(overrides)
    return block


class RawRetentionTests(unittest.TestCase):
    """SPEC-001 v2.1 R6, R10: raw copies are T1 only, 30 days, lane prefix, lifecycle rule first."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.packets = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def load(self, payload: dict[str, Any], *, approved: bool = True) -> Any:
        from crawl_gateway.packet import load_packet

        (self.packets / f"{LANE}.yaml").write_text(yaml.safe_dump(payload), encoding="utf-8")
        return load_packet(self.packets, LANE, today=TODAY, require_approved=approved)

    def test_no_block_means_no_raw_copy(self) -> None:
        packet = self.load(_packet())
        self.assertFalse(packet.keep_raw)
        self.assertEqual(packet.raw_prefix, "")

    def test_valid_t1_raw_block_is_loaded(self) -> None:
        packet = self.load(_packet(raw_retention=_raw()))
        self.assertTrue(packet.keep_raw)
        self.assertEqual(packet.raw_prefix, f"landing/raw/crawl/{LANE}/")
        self.assertEqual(packet.raw_lifecycle_rule, "raw-crawl-30d")

    def test_keep_raw_false_ignores_the_other_fields(self) -> None:
        packet = self.load(_packet(raw_retention=_raw(keep_raw=False, prefix="x", expire_days=999)))
        self.assertFalse(packet.keep_raw)

    def test_invalid_raw_blocks_are_refused_even_for_drafts(self) -> None:
        cases = {
            "raw_keep_not_t1": _packet(tier="T2", raw_retention=_raw()),
            "raw_prefix_invalid": _packet(raw_retention=_raw(prefix="landing/raw/crawl/other-lane/")),
            "raw_expire_days_invalid": _packet(raw_retention=_raw(expire_days=60)),
            "raw_keep_invalid": _packet(raw_retention=_raw(keep_raw="yes")),
            "packet_shape": _packet(raw_retention=["keep_raw"]),
        }
        for reason, payload in cases.items():
            for approved in (True, False):
                with self.subTest(reason=reason, approved=approved):
                    with self.assertRaises(PacketInvalid) as caught:
                        self.load(payload, approved=approved)
                    self.assertEqual(str(caught.exception), reason)

    def test_expire_days_true_is_not_thirty(self) -> None:
        with self.assertRaises(PacketInvalid):
            self.load(_packet(raw_retention=_raw(expire_days=True)))

    def test_approval_needs_a_lifecycle_rule(self) -> None:
        payload = _packet(raw_retention=_raw(lifecycle_rule=None))
        self.assertTrue(self.load(payload, approved=False).keep_raw)
        with self.assertRaises(PacketInvalid) as caught:
            self.load(payload)
        self.assertEqual(str(caught.exception), "raw_lifecycle_missing")

    def test_raw_copy_check_is_required(self) -> None:
        payload = _packet()
        del payload["checks"]["raw_copy_declared"]
        with self.assertRaises(PacketInvalid) as caught:
            self.load(payload, approved=False)
        self.assertEqual(str(caught.exception), "check_missing:raw_copy_declared")


if __name__ == "__main__":
    unittest.main(verbosity=1)
