#!/usr/bin/env python3
"""Tests for T1 raw response copies (SPEC-001 v2.1 R6, R10, R12). No network, file:// lake."""

from __future__ import annotations

import gzip
import json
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

from crawl_gateway import AccessRefused, Gateway  # noqa: E402
from crawl_gateway.adapters import shopee_affiliate as sa  # noqa: E402
from crawl_gateway.packet import REQUIRED_CHECKS  # noqa: E402
from crawl_gateway.raw import RawStore, lifecycle_covers  # noqa: E402
from data_lake.storage import ObjectStore, StorageError  # noqa: E402

LANE = sa.LANE
HOST = "open-api.affiliate.shopee.co.th"
TODAY = date(2026, 11, 29)
CREDS = sa.Credentials("APPID-123", "SECRET-XYZ")
RULE = "raw-crawl-30d"
PREFIX = f"landing/raw/crawl/{LANE}/"


def _packet(**raw: Any) -> dict[str, Any]:
    block = {"keep_raw": True, "prefix": PREFIX, "expire_days": 30, "lifecycle_rule": RULE}
    block.update(raw)
    return {
        "schema_version": "solo-empire.crawl-legal-packet.v1",
        "lane": LANE,
        "coverage_product": "marketplace",
        "tier": "T1",
        "status": "approved",
        "version": 3,
        "review_by": "2027-05-29",
        "allowed_hosts": [HOST],
        "limits": {"min_interval_seconds": 2, "max_requests_per_run": 50, "daily_call_quota": 10, "cache_ttl_hours": 20},
        "fields_allowed": list(sa.to_record({}, "x").keys()),
        "personal_fields_kept": [],
        "raw_retention": block,
        "checks": {name: {"result": "pass"} for name in REQUIRED_CHECKS},
        "approval": {"approved_by": "owner", "approved_at": "2026-11-29"},
    }


def _rule(**overrides: Any) -> dict[str, Any]:
    rule: dict[str, Any] = {
        "ID": RULE,
        "Status": "Enabled",
        "Filter": {"Prefix": "landing/raw/"},
        "Expiration": {"Days": 30},
    }
    rule.update(overrides)
    return rule


def _page_body(n: int = 2) -> bytes:
    nodes = [
        {
            "itemId": 1000 + i,
            "productName": f"Watch {i}",
            "priceMin": "1990",
            "priceMax": "2490",
            "priceDiscountRate": 10,
            "sales": 5,
            "ratingStar": "4.5",
            "shopId": 77,
            "productLink": f"https://shopee.co.th/product/77/{1000 + i}",
        }
        for i in range(n)
    ]
    body = {"data": {"productOfferV2": {"nodes": nodes, "pageInfo": {"page": 1, "limit": 50, "hasNextPage": False}}}}
    return json.dumps(body, ensure_ascii=False).encode("utf-8")


class Clock:
    def __init__(self) -> None:
        self.now = 1_764_400_000.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class RawTests(unittest.TestCase):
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
        self.lake_root = base / "lake"
        self.lake = ObjectStore(self.lake_root.as_uri())
        self.rules: list[dict[str, Any]] = [_rule()]
        self.write_packet(_packet())
        self.clock = Clock()
        self.requests: list[httpx.Request] = []
        self.responses: list[Callable[[httpx.Request], httpx.Response]] = []
        self.raw = RawStore(self.lake, lifecycle_rules=lambda: self.rules, run_id="run-1")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def write_packet(self, payload: dict[str, Any]) -> None:
        (self.packets / f"{LANE}.yaml").write_text(yaml.safe_dump(payload), encoding="utf-8")

    def _handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.responses:
            return self.responses.pop(0)(request)
        return httpx.Response(200, content=_page_body(), headers={"Content-Type": "application/json"}, request=request)

    def gateway(self, raw: RawStore | None | bool = True) -> Gateway:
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
            raw_store=self.raw if raw is True else (raw or None),
        )

    def search(self, gw: Gateway, keyword: str = "watch") -> list[dict[str, Any]]:
        return sa.ShopeeAffiliateClient(gw, CREDS).search(keyword, max_pages=1)

    def raw_keys(self) -> list[str]:
        return self.lake.list_keys("landing/raw/")

    def audit(self) -> list[dict[str, Any]]:
        path = self.state_dir / "audit.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []

    def test_body_is_kept_as_received_with_manifest(self) -> None:
        records = self.search(self.gateway())
        self.assertEqual(len(records), 2)
        keys = self.raw_keys()
        self.assertEqual(len(keys), 1)
        key = keys[0]
        self.assertTrue(key.startswith(f"{PREFIX}dt=2025-11-29/run-1/"), key)
        self.assertTrue(key.endswith(".json.gz"))
        self.assertEqual(gzip.decompress(self.lake.get_bytes(key)), _page_body())
        [manifest_key] = self.raw.write_manifests()
        self.assertEqual(manifest_key, f"control/manifests/source=crawl-raw/lane={LANE}/run_id=run-1.json")
        manifest = json.loads(self.lake.get_bytes(manifest_key))
        self.assertEqual(manifest["lifecycle_rule"], RULE)
        self.assertEqual(manifest["expire_days"], 30)
        self.assertEqual(manifest["packet_version"], 3)
        [entry] = manifest["objects"]
        self.assertEqual(entry["key"], key)
        self.assertIn(entry["request_hash"], key)
        self.assertEqual(len(entry["sha256"]), 64)

    def test_raw_key_and_manifest_carry_no_credentials_or_query(self) -> None:
        self.search(self.gateway(), keyword="secret-keyword")
        self.raw.write_manifests()
        for key in self.lake.list_keys(""):
            self.assertNotIn("APPID-123", key)
            self.assertNotIn("secret-keyword", key)
        manifest = self.lake.get_bytes(self.lake.list_keys("control/")[0]).decode("utf-8")
        for secret in ("APPID-123", "SECRET-XYZ", "secret-keyword", "Watch 0"):
            self.assertNotIn(secret, manifest)

    def test_missing_or_wrong_lifecycle_rule_refuses_before_any_request(self) -> None:
        cases = {
            "no_rules": [],
            "other_id": [_rule(ID="other")],
            "disabled": [_rule(Status="Disabled")],
            "too_long": [_rule(Expiration={"Days": 60})],
            "no_expiry": [_rule(Expiration={})],
            "whole_bucket": [_rule(Filter={"Prefix": ""})],
            "outside_raw_root": [_rule(Filter={"Prefix": "landing/"})],
            "other_lane": [_rule(Filter={"Prefix": "landing/raw/crawl/other-lane/"})],
            "tag_filter": [_rule(Filter={"And": {"Prefix": "landing/raw/", "Tags": [{"Key": "k", "Value": "v"}]}})],
        }
        for name, rules in cases.items():
            with self.subTest(case=name):
                self.rules = rules
                self.raw = RawStore(self.lake, lifecycle_rules=lambda: self.rules, run_id="run-1")
                self.requests.clear()
                with self.assertRaises(AccessRefused) as caught:
                    self.search(self.gateway())
                self.assertEqual(caught.exception.reason, "raw_lifecycle_unverified")
                self.assertEqual(self.requests, [])
                self.assertEqual(self.raw_keys(), [])
        quota = self.state_dir / "quota.json"
        self.assertFalse(quota.exists() and json.loads(quota.read_text()).get(LANE, {}).get("count"))

    def test_lifecycle_read_error_refuses(self) -> None:
        def broken() -> list[dict[str, Any]]:
            raise StorageError("lifecycle_read_failed")

        self.raw = RawStore(self.lake, lifecycle_rules=broken, run_id="run-1")
        with self.assertRaises(AccessRefused):
            self.search(self.gateway())
        self.assertEqual(self.requests, [])

    def test_exact_lane_prefix_rule_and_shorter_expiry_are_accepted(self) -> None:
        self.rules = [_rule(Filter={"Prefix": PREFIX}, Expiration={"Days": 7})]
        self.search(self.gateway())
        self.assertEqual(len(self.raw_keys()), 1)

    def test_legacy_top_level_prefix_rule(self) -> None:
        rule = _rule()
        del rule["Filter"]
        rule["Prefix"] = "landing/raw/crawl/"
        self.rules = [rule]
        self.search(self.gateway())
        self.assertEqual(len(self.raw_keys()), 1)

    def test_lifecycle_is_read_once_per_run(self) -> None:
        reads: list[int] = []

        def counted() -> list[dict[str, Any]]:
            reads.append(1)
            return [_rule()]

        self.raw = RawStore(self.lake, lifecycle_rules=counted, run_id="run-1")
        gw = self.gateway()
        self.search(gw, "a")
        self.search(gw, "b")
        self.assertEqual(len(reads), 1)
        self.assertEqual(len(self.raw_keys()), 2)

    def test_keep_raw_false_writes_nothing(self) -> None:
        self.write_packet(_packet(keep_raw=False))
        self.rules = []  # not even checked
        self.search(self.gateway())
        self.assertEqual(self.raw_keys(), [])

    def test_no_raw_store_writes_nothing(self) -> None:
        self.search(self.gateway(raw=None))
        self.assertEqual(self.raw_keys(), [])
        self.assertFalse(self.lake_root.exists())

    def test_cache_hit_keeps_nothing_new(self) -> None:
        gw = self.gateway()
        self.search(gw)
        self.search(gw)
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(len(self.raw_keys()), 1)

    def test_error_statuses_are_not_kept(self) -> None:
        self.responses = [
            lambda r: httpx.Response(429, json={"error": "slow down"}, request=r),
        ]
        self.search(self.gateway())
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(len(self.raw_keys()), 1)  # only the 200 after the back-off
        self.assertEqual(gzip.decompress(self.lake.get_bytes(self.raw_keys()[0])), _page_body())

    def test_graphql_error_body_is_kept_for_reparse(self) -> None:
        body = json.dumps({"errors": [{"message": "x", "extensions": {"code": 11001}}]}).encode()
        self.responses = [lambda r: httpx.Response(200, content=body, request=r)]
        with self.assertRaises(AccessRefused):
            self.search(self.gateway())
        [key] = self.raw_keys()
        self.assertEqual(gzip.decompress(self.lake.get_bytes(key)), body)

    def test_write_failure_is_audited_and_not_fatal(self) -> None:
        class Failing(RawStore):
            def put(self, *args: Any, **kwargs: Any) -> str:
                raise StorageError("down")

        self.raw = Failing(self.lake, lifecycle_rules=lambda: self.rules, run_id="run-1")
        records = self.search(self.gateway())
        self.assertEqual(len(records), 2)
        self.assertIn("raw.write_failed", [line["event"] for line in self.audit()])

    def test_erase_lane_deletes_only_that_lane_and_is_audited(self) -> None:
        self.search(self.gateway())
        self.lake.put_bytes("landing/raw/crawl/other-lane/dt=2025-11-29/run-1/x.json.gz", b"x")
        self.lake.put_bytes(f"landing/raw/crawl/{LANE}-2/dt=2025-11-29/run-1/y.json.gz", b"y")
        deleted = self.gateway().erase_raw(LANE, actor="owner", note="takedown test")
        self.assertEqual(deleted, 1)
        self.assertEqual(
            self.raw_keys(),
            [
                f"landing/raw/crawl/{LANE}-2/dt=2025-11-29/run-1/y.json.gz",
                "landing/raw/crawl/other-lane/dt=2025-11-29/run-1/x.json.gz",
            ],
        )
        erased = [line for line in self.audit() if line["event"] == "raw.erased"]
        self.assertEqual(erased[0]["objects"], 1)

    def test_erase_rejects_bad_lane_names(self) -> None:
        for lane in ("", "a/../b", "../x", "A"):
            with self.subTest(lane=lane), self.assertRaises(AccessRefused):
                self.gateway().erase_raw(lane, actor="owner", note="n")

    def test_erase_without_store_is_refused(self) -> None:
        with self.assertRaises(AccessRefused):
            self.gateway(raw=None).erase_raw(LANE, actor="owner", note="n")

    def test_put_without_verified_rule_is_refused(self) -> None:
        from crawl_gateway.packet import load_packet

        packet = load_packet(self.packets, LANE, today=TODAY)
        with self.assertRaises(AccessRefused):
            self.raw.put(packet, request_hash="h", body=b"{}", fetched_at=self.clock.now)

    def test_lifecycle_covers_with_store_prefix(self) -> None:
        rules = [_rule(Filter={"Prefix": "lake/landing/raw/"})]
        self.assertTrue(
            lifecycle_covers(rules, rule_id=RULE, full_lane_prefix=f"lake/{PREFIX}", full_raw_root="lake/landing/raw/")
        )
        self.assertFalse(
            lifecycle_covers(rules, rule_id=RULE, full_lane_prefix=PREFIX, full_raw_root="landing/raw/")
        )


if __name__ == "__main__":
    unittest.main(verbosity=1)
