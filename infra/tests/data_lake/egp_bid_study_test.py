#!/usr/bin/env python3
"""The tender study on made-up tenders: what it keeps, that the past never sees the test, and that it can tell a real
pattern from noise."""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
import random
import sys
import unittest
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import egp_bid_study as study  # noqa: E402


def tender(**changes: Any) -> dict[str, Any]:
    return {
        "project_name": "ประกวดราคาจ้างพัฒนาระบบสารสนเทศ ด้วยวิธีประกวดราคาอิเล็กทรอนิกส์ (e-bidding)",
        "project_type_name": "จ้างทำของ/จ้างเหมาบริการ", "purchase_method_name": "ประกวดราคาอิเล็กทรอนิกส์ (e-bidding)",
        "dept_name": "กรมตัวอย่าง", "price_build": "1000000", "sum_price_agree": "900000",
        "announce_date": "2025-12-01", "transaction_date": "2026-01-05",
    } | changes


def made_up(pattern: bool, n: int = 900, seed: int = 4) -> list[dict[str, Any]]:
    """Tenders of 90 buyers; with a pattern, big ones go for much less than small ones."""
    rng, rows = random.Random(seed), []
    for i in range(n):
        big = rng.random() < 0.5
        discount = min(max(rng.gauss(0.3 if big and pattern else 0.05, 0.03), 0), 0.8)
        price = 20_000_000 if big else 1_000_000
        rows.append(tender(dept_name=f"กรมที่ {rng.randrange(90)}", price_build=price, sum_price_agree=price * (1 - discount),
                           announce_date=(dt.date(2026, 1, 1) + dt.timedelta(days=i // 4)).isoformat(),
                           transaction_date=(dt.date(2026, 1, 11) + dt.timedelta(days=i // 4)).isoformat()))
    return rows


class SelectTest(unittest.TestCase):
    def test_a_tender_keeps_its_discount(self) -> None:
        kept, left_out = study.select([tender()])
        self.assertAlmostEqual(kept[0]["discount"], 0.1)
        self.assertEqual((kept[0]["band"], kept[0]["kind"], kept[0]["buyer_type"]), ("under 2 million", "build or service", "department"))
        self.assertEqual(left_out, {})

    def test_every_row_left_out_is_counted_with_its_reason(self) -> None:
        kept, left_out = study.select([
            tender(purchase_method_name="เฉพาะเจาะจง"),
            tender(project_type_name="จ้างก่อสร้าง"),
            tender(project_name="ประกวดราคาจ้างพัฒนาระบบประปาหมู่บ้าน ด้วยวิธีประกวดราคาอิเล็กทรอนิกส์ (e-bidding)"),
            tender(price_build="0"), tender(sum_price_agree=""), tender(transaction_date=""),
            tender(announce_date="บริษัท ตัวอย่าง จำกัด"), tender(announce_date="2026-02-01"),
            tender(price_build="200000", sum_price_agree="1194000"),
        ], odd_prices=False)
        self.assertEqual(kept, [])
        self.assertEqual(left_out, {"not open e-bidding": 1, "not IT work by its name": 2, "no price or date": 5,
                                    "price far from the reference price, not checked": 1})

    def test_a_price_far_from_the_reference_counts_unless_asked_otherwise(self) -> None:
        odd = tender(price_build="200000", sum_price_agree="1194000")
        self.assertEqual([len(study.select([odd], odd_prices=o)[0]) for o in (False, True)], [0, 1])
        self.assertEqual(len(study.select([odd])[0]), 1)

    def test_the_words_for_the_tender_method_do_not_make_it_it_work(self) -> None:
        for method in ("", "(e-bidding)", " (e-bidding)", "  ( e-bidding )"):
            name = f"ประกวดราคาซื้อรถบรรทุกน้ำ ด้วยวิธีประกวดราคาอิเล็กทรอนิกส์{method}"
            self.assertEqual(study.select([tender(project_name=name)])[0], [])
            for other in ("ราคา  อิเล็ก", "ราคาทางอิเล็ก", "ราคาด้วยวิธีการทางอิเล็ก", "ราคา (ทางอิเล็ก", "ราคา ด้วยวิธีการ ทางอิเล็ก", "ราคา ด้วย วิธี การ ทาง อิเล็ก"):
                self.assertEqual(study.select([tender(project_name=name.replace("ราคาอิเล็ก", other))])[0], [], other)
        self.assertEqual(len(study.select([tender(project_name="ประกวดราคาซื้อระบบลายมือชื่ออิเล็กทรอนิกส์ ด้วยวิธีประกวดราคาอิเล็กทรอนิกส์")])[0]), 1)

    def test_only_odd_prices_in_the_test_leave_the_main_result(self) -> None:
        rows = made_up(False, 200)
        first = study.both(rows, draws=20, with_model=False)
        self.assertIsNotNone(first["without_odd_prices"])
        self.assertEqual(study.both(rows, cut=first["cut_off"], draws=20, with_model=False), first)
        odd = [r | {"sum_price_agree": 9 * float(r["price_build"])} if r["announce_date"] >= rows[140]["announce_date"] else r for r in rows]
        result = study.both(odd, draws=20, with_model=False)
        self.assertIsNone(result["without_odd_prices"])
        self.assertIn("group", result["guesses"])


class SplitTest(unittest.TestCase):
    def test_the_past_was_signed_before_any_test_tender_was_announced(self) -> None:
        kept, _ = study.select(made_up(False, 200))
        past, test = study.split(kept)
        self.assertLess(max(r["signed"] for r in past), min(r["announced"] for r in test))
        between = [r for r in kept if r not in past and r not in test]
        self.assertTrue(between)
        self.assertTrue(all(r["announced"] < test[0]["announced"] <= r["signed"] for r in between))

    def test_the_order_of_the_file_changes_nothing(self) -> None:
        rows = made_up(False, 200)
        same_day = [{**r, "announce_date": rows[0]["announce_date"], "transaction_date": rows[0]["transaction_date"]} for r in rows[:4]]
        self.assertEqual(study.study(rows + same_day, draws=20, with_model=False),
                         study.study([*reversed(rows + same_day)], draws=20, with_model=False))

    def test_the_fingerprint_changes_with_the_data(self) -> None:
        kept, _ = study.select(made_up(False, 60))
        self.assertNotEqual(study.fingerprint(kept), study.fingerprint(kept[1:]))
        self.assertNotEqual(study.fingerprint(kept), study.fingerprint([{**kept[0], "kind": "another"}, *kept[1:]]))

    def test_ten_million_is_not_over_ten_million(self) -> None:
        bands = [study.select([tender(price_build=p, sum_price_agree=p)])[0][0]["band"] for p in (1_999_999, 2_000_000, 10_000_000, 10_000_001)]
        self.assertEqual(bands, ["under 2 million", "2 to 10 million", "2 to 10 million", "over 10 million"])

    def test_a_given_cut_off_day_is_kept(self) -> None:
        kept, _ = study.select(made_up(False, 200))
        self.assertEqual(study.split(kept, cut="2026-01-20")[1][0]["announced"], "2026-01-20")

    def test_a_handful_of_tenders_still_has_a_result(self) -> None:
        self.assertEqual(study.study(made_up(False, 72)[::4], draws=20, with_model=False)["discount"]["all"]["tenders"], 18)

    def test_one_single_day_cannot_be_split(self) -> None:
        kept, _ = study.select([tender() for _ in range(10)])
        with self.assertRaises(ValueError):
            study.split(kept)


class ScoreTest(unittest.TestCase):
    def test_quantile_between_two_values(self) -> None:
        self.assertEqual(study.quantile([3, 1, 2], 0.5), 2)
        self.assertAlmostEqual(study.quantile([0, 1], 0.25), 0.25)

    def test_pinball_costs_more_on_the_side_that_should_be_rare(self) -> None:
        self.assertAlmostEqual(study.pinball(1.0, 0.0, 0.9), 0.9)
        self.assertAlmostEqual(study.pinball(0.0, 1.0, 0.9), 0.1)
        self.assertEqual(study.pinball(0.4, 0.4, 0.5), 0)

    def test_the_same_guess_makes_no_difference(self) -> None:
        kept, _ = study.select(made_up(False, 100))
        guesses = study.guess_overall(kept, kept)
        self.assertEqual(study.difference(kept, guesses, guesses, draws=50), (0, 0, 0))

    def test_a_small_group_is_pulled_towards_all_tenders(self) -> None:
        kept, _ = study.select(made_up(False, 200) + [tender(project_type_name="ซื้อ", sum_price_agree="500000")])
        rare = next(r for r in kept if r["kind"] == "buy or rent")
        median = study.guess_group(kept, [rare])[0][study.QUANTILES.index(0.5)]
        self.assertLess(median, 0.1)  # one tender at 50 % must not set the guess


class StudyTest(unittest.TestCase):
    def test_a_real_pattern_is_found(self) -> None:
        result = study.study(made_up(True), draws=300, with_model=False)
        self.assertTrue(result["guesses"]["group"]["better"])
        self.assertLess(result["guesses"]["group"]["loss"], result["guesses"]["overall"]["loss"])

    def test_noise_is_not_called_a_pattern(self) -> None:
        self.assertFalse(study.study(made_up(False), draws=300, with_model=False)["guesses"]["group"]["better"])

    @unittest.skipUnless(importlib.util.find_spec("sklearn"), "scikit-learn is in the analysis extra")
    def test_the_model_finds_the_pattern_and_its_points_are_in_order(self) -> None:
        kept, _ = study.select(made_up(True))
        past, test = study.split(kept)
        self.assertTrue(all(g == sorted(g) for g in study.guess_model(past, test)))
        self.assertTrue(study.study(made_up(True), draws=300)["guesses"]["model"]["better"])

    def test_the_result_is_the_same_every_time(self) -> None:
        rows = made_up(True, 300)
        once = study.study(rows, draws=100, with_model=False)
        self.assertEqual(once, study.study(rows[::-1], draws=100, with_model=False))

    def test_no_buyer_or_project_is_named_and_small_groups_are_left_out(self) -> None:
        rows = made_up(False, 300) + [tender(dept_name="โรงพยาบาลตัวอย่าง", announce_date="2026-01-02", transaction_date="2026-01-12") for _ in range(19)]
        result = study.study(rows, draws=20, with_model=False)
        text = json.dumps(result, ensure_ascii=False)
        self.assertNotIn("กรมที่", text)
        self.assertNotIn("ประกวดราคา", text)
        self.assertNotIn("hospital or health", result["discount"])

    def test_the_chart_shows_prices_above_the_reference(self) -> None:
        points = {"tenders": 30, "p10": -0.12, "p25": -0.05, "p50": 0.0, "p75": 0.1, "p90": 0.3, "under_1_percent": 0.6}
        text = study.chart({"discount": {"all": points}})
        self.assertIn(">-20%<", text)
        self.assertIn(">0%<", text)

    def test_the_chart_is_valid_and_shows_every_group(self) -> None:
        result = study.study(made_up(True, 300), draws=20, with_model=False)
        root = ElementTree.fromstring(study.chart(result))
        text = " ".join(t.text or "" for t in root.iter("{http://www.w3.org/2000/svg}text"))
        for name in result["discount"]:
            self.assertIn(study.NAMES[name], text)


class PublishedResultTest(unittest.TestCase):
    def test_the_report_quotes_the_published_result(self) -> None:
        folder = ROOT / "docs" / "studies" / "egp-bid-discount"
        result = json.loads((folder / "result.json").read_text(encoding="utf-8"))
        report = (folder / "README.md").read_text(encoding="utf-8")
        every = result["discount"]["all"]
        for value in (f"{every['p50']:.1%}", f"{every['p90']:.1%}", f"{every['under_1_percent']:.0%}",
                      str(result["tenders"]), str(result["test"]["tenders"]), str(result["past"]["tenders"]), str(result["in_neither"])):
            self.assertIn(value, report)
        usual = result["without_odd_prices"]["guesses"]
        self.assertIn(" ".join(str(guess["loss"]) for guess in usual.values()), report)
        self.assertEqual([guess.get("better", False) for guess in usual.values()], [guess.get("better", False) for guess in result["guesses"].values()])
        for guess in result["guesses"].values():
            inside, low, high = (100 * value for value in guess["inside_80_percent_range"])
            row = next(line for line in report.splitlines() if f"| {inside:.1f}% ({low:.1f} ถึง {high:.1f}) |" in line)
            self.assertIn(f"| {guess['loss']} |", row)
            for value in guess.get("against_overall", []):
                self.assertIn(f"{value:.5f}", row)


if __name__ == "__main__":
    unittest.main()
