#!/usr/bin/env python3
"""Tests for the e-GP Silver → dbt marts → Gold runner (docs/specs/gov-procurement.md, Silver and Gold)."""

from __future__ import annotations

import sys
import tempfile
import time
import unittest
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import gov_procurement as gp  # noqa: E402
from data_lake import gov_procurement_marts as gm  # noqa: E402
from data_lake.query import query_parquet  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

NOW = datetime(2026, 11, 30, 2, 0, tzinfo=timezone.utc)
COMPANY = "0105561234567"
PERSON = "3100500123456"


def project(pid: str, **over) -> dict:
    item = {
        "project_id": pid,
        "project_name": f"จ้างพัฒนาระบบสารสนเทศ {pid}",
        "project_type_name": "จ้างทำของ",
        "dept_name": "กรมตัวอย่าง",
        "dept_sub_name": "กอง",
        "purchase_method_group_name": "ประกาศเชิญชวน",
        "purchase_method_name": "e-bidding",
        "announce_date": "4 ธ.ค. 68",
        "transaction_date": "7 ต.ค. 69",
        "project_money": 1_000_000,
        "price_build": 900_000,
        "sum_price_agree": 810_000,
        "year": 2570,
        "province": "กรุงเทพมหานคร",
        "district": "ดุสิต",
        "subdistrict": "ดุสิต",
        "project_status": "ระหว่างดำเนินการ",
        "project_location": {"lat": 13.7, "lon": 100.5},
        "contract": [
            {
                "winner_tin": COMPANY,
                "winner_name": "บริษัท ก จำกัด",
                "contract_no": f"{pid}/1",
                "contract_date": "7 ต.ค. 69",
                "contract_finish_date": "-",
                "price_agree": 810_000,
                "status": "ระหว่างดำเนินการ",
            }
        ],
    }
    item.update(over)
    return item


class Api:
    def __init__(self, items):
        self.items = items

    def __call__(self, params):
        data = self.items[params["offset"] : params["offset"] + params["limit"]]
        return {"success": True, "code": 200, "total": len(self.items), "data": data}


def capture(uri: str, items: list[dict]) -> None:
    gp.capture(
        Api(items),
        keywords=["ระบบสารสนเทศ"],
        years=[2570],
        data_lake_uri=uri,
        max_requests=5,
        sleep=lambda s: None,
    )


def gold_rows(
    uri: str, result: dict, mart: str, sql: str = "SELECT * FROM lake_table"
) -> list[dict]:
    store = ObjectStore(uri)
    path = store.object_uri(result["marts"][mart]["key"])
    return query_parquet(
        urllib.parse.unquote(path[len("file://"):]) if path.startswith("file://") else path, sql
    )


class MartsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.uri = self.tmp.name
        person = project("p", contract=[
            {"winner_tin": PERSON, "winner_name": "นายสมชาย ใจดี", "contract_no": "p/1",
             "contract_date": "8 ต.ค. 69", "price_agree": 30_000},
            # A second individual on the same contract: both mask to บุคคลธรรมดา, one winners row.
            {"winner_tin": "3100500999999", "winner_name": "นางสมศรี ใจดี", "contract_no": "p/1",
             "contract_date": "8 ต.ค. 69", "price_agree": 20_000}],
            project_money=60_000,
            price_build=0,
            sum_price_agree=50_000,
        )
        capture(self.uri, [project("a"), person])
        time.sleep(1.1)  # received_at has one-second resolution
        capture(
            self.uri,
            [
                # Correction: the transaction date moves back (7 → 1 Oct) and the money changes.
                project("a", project_money=2_000_000, transaction_date="1 ต.ค. 69"),
                person,
                project("c", dept_name="กรมใหม่", transaction_date="20 ต.ค. 69", year="2570"),
            ],
        )
        self.result = gm.run_egp_marts(data_lake_uri=self.uri, now=NOW)

    def tearDown(self):
        self.tmp.cleanup()

    def test_publishes_every_mart(self):
        self.assertEqual(self.result["status"], "success")
        self.assertEqual(set(self.result["marts"]), set(gm.EGP_MARTS))
        self.assertEqual(self.result["silver"]["record_count"], 3)

    def test_contracts_latest_version_first_seen_and_baseline(self):
        rows = {r["id"]: r for r in gold_rows(self.uri, self.result, "egp_contracts")}
        self.assertEqual(sorted(rows), ["a", "c", "p"])
        self.assertEqual(float(rows["a"]["project_money"]), 2_000_000)
        self.assertTrue(rows["a"]["is_baseline"])
        self.assertTrue(rows["p"]["is_baseline"])
        self.assertFalse(rows["c"]["is_baseline"])
        self.assertGreater(rows["c"]["first_seen_at"], rows["a"]["first_seen_at"])
        self.assertEqual(str(rows["c"]["transaction_date"]), "2026-10-20")
        # The newest arrival wins even though its event_time (transaction date) is earlier.
        self.assertEqual(str(rows["a"]["transaction_date"]), "2026-10-01")
        # A fiscal year sent as digit text is kept.
        self.assertEqual(int(rows["c"]["fiscal_year"]), 2570)
        self.assertAlmostEqual(float(rows["a"]["savings_pct"]), 0.1, places=6)
        self.assertIsNone(rows["p"]["savings_pct"])  # reference price 0
        self.assertIn("ระบบสารสนเทศ", rows["a"]["keywords"])
        self.assertEqual(rows["a"]["winners"], "บริษัท ก จำกัด")

    def test_no_personal_data_in_gold(self):
        for mart in gm.EGP_MARTS:
            blob = str(gold_rows(self.uri, self.result, mart))
            self.assertNotIn(PERSON, blob, mart)
            self.assertNotIn("สมชาย", blob, mart)
            self.assertNotIn("สมศรี", blob, mart)
        winners = gold_rows(self.uri, self.result, "egp_contract_winners")
        person_rows = [w for w in winners if w["project_id"] == "p"]
        self.assertEqual(len(person_rows), 1)
        person = person_rows[0]
        self.assertEqual(float(person["price_agree"]), 50_000)
        self.assertEqual(int(person["contract_lines"]), 2)
        self.assertIsNone(person["winner_tin"])
        self.assertFalse(person["is_juristic"])
        top = gold_rows(self.uri, self.result, "egp_top_winners")
        self.assertEqual([t["winner_name"] for t in top], ["บริษัท ก จำกัด"])
        self.assertEqual(int(top[0]["projects"]), 2)

    def test_awards_by_agency_month(self):
        rows = gold_rows(
            self.uri,
            self.result,
            "egp_awards_by_agency_month",
            "SELECT month::VARCHAR AS m, dept_name, contracts FROM lake_table ORDER BY dept_name",
        )
        self.assertEqual(
            [(r["m"], r["dept_name"], int(r["contracts"])) for r in rows],
            [("2026-10-01", "กรมตัวอย่าง", 2), ("2026-10-01", "กรมใหม่", 1)],
        )

    def test_replay_writes_nothing_new(self):
        again = gm.run_egp_marts(data_lake_uri=self.uri, now=NOW)
        self.assertEqual(again["gold_run_id"], self.result["gold_run_id"])
        self.assertTrue(again["manifest_existed"])
        self.assertTrue(again["pointer_existed"])

    def test_newest_gold_contracts_for_the_digest(self):
        rows = gm.read_gold_contracts(self.uri)
        self.assertEqual(sorted(r["id"] for r in rows), ["a", "c", "p"])


class SilverQualityTests(unittest.TestCase):
    def test_row_without_transaction_date_is_quarantined(self):
        with tempfile.TemporaryDirectory() as uri:
            capture(uri, [project("ok"), project("bad", transaction_date="-")])
            result = gm.run_egp_marts(data_lake_uri=uri, now=NOW, max_invalid_ratio=0.5)
            self.assertEqual(result["silver"]["record_count"], 1)
            self.assertEqual(result["silver"]["invalid_count"], 1)
            with self.assertRaises(Exception):
                gm.run_egp_marts(data_lake_uri=uri, now=NOW)  # 50 % invalid > 2 %

    def test_negative_contract_line_fails_the_run(self):
        bad = project("neg", contract=[
            {"winner_tin": COMPANY, "winner_name": "บริษัท ก จำกัด", "contract_no": "n/1", "price_agree": 900},
            {"winner_tin": COMPANY, "winner_name": "บริษัท ก จำกัด", "contract_no": "n/1", "price_agree": -100}])
        with tempfile.TemporaryDirectory() as uri:
            capture(uri, [project("ok"), bad])
            with self.assertRaises(Exception):
                gm.run_egp_marts(data_lake_uri=uri, now=NOW)

    def test_empty_gold_reads_as_empty(self):
        with tempfile.TemporaryDirectory() as uri:
            self.assertEqual(gm.read_gold_contracts(uri), [])


if __name__ == "__main__":
    unittest.main()
