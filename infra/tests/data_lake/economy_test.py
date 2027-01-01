#!/usr/bin/env python3
"""Offline tests of the economy warehouse (spec: docs/specs/economy.md). Every figure here is made up."""

from __future__ import annotations

import contextlib
import copy
import io
import json
import sys
import tempfile
import unittest
import urllib.error
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake.economy import analysis, build, sources  # noqa: E402
from data_lake.economy.fetch import SourceError, http_fetch  # noqa: E402
from data_lake.economy.model import (  # noqa: E402
    Flow,
    Link,
    Series,
    check,
    period_end,
    year_before,
)

NOW = datetime(2026, 12, 31, 2, 0, tzinfo=timezone.utc)
TODAY = NOW.date()


def months(first: int, values: list[float]) -> list[tuple[str, float]]:
    return [(f"{first + i // 12}-{i % 12 + 1:02d}", v) for i, v in enumerate(values)]


def line(sid: str, values: list[float], **kw) -> Series:
    fields = {
        "source": "bls",
        "name": sid,
        "module": "labor-market",
        "level": "country",
        "entity": "USA",
        "unit": "พันคน",
        "freq": "M",
        "kind": "count",
    }
    first = 2026 - len(values) // 12 + 1
    return Series(id=sid, points=months(first, values), **{**fields, **kw})


def study(*series: Series) -> tuple[dict, dict, dict]:
    by_id = {s.id: s for s in series}
    return (
        {k: analysis.measure(s) for k, s in by_id.items()},
        by_id,
        {k: 0.9 for k in by_id},
    )


class Periods(unittest.TestCase):
    def test_end_and_year_before(self):
        self.assertEqual(period_end("2026"), date(2026, 12, 31))
        self.assertEqual(period_end("2026-Q1"), date(2026, 3, 31))
        self.assertEqual(period_end("2026-Q4"), date(2026, 12, 31))
        self.assertEqual(period_end("2028-02"), date(2028, 2, 29))
        self.assertEqual(period_end("2026-12-28"), date(2026, 12, 28))
        self.assertEqual(year_before("2028-02-29"), "2027-02-28")
        self.assertEqual(year_before("2026-Q3"), "2025-Q3")


class Contract(unittest.TestCase):
    def test_good_and_bad_series(self):
        self.assertEqual(check(line("a", [1.0] * 24)), [])
        self.assertIn("points", check(line("a", [1.0])))
        self.assertIn("module", check(line("a", [1.0, 2.0], module="x")))
        self.assertIn("negative", check(line("a", [1.0, -2.0])))
        self.assertIn(
            "share outside 0-100", check(line("a", [1.0, 120.0], kind="share"))
        )
        wrong = line("a", [1.0, 2.0])
        wrong.points.reverse()
        self.assertIn("order", check(wrong))
        wrong.points = [("2026-13", 1.0), ("2026-14", 1.0)]
        self.assertIn("period", check(wrong))


class Numbers(unittest.TestCase):
    def test_cells(self):
        self.assertEqual(sources.number("1,234.5"), 1234.5)
        self.assertEqual(sources.number("24.7%"), 24.7)
        self.assertEqual(sources.number("-.5"), -0.5)
        for empty in ("", None, "ND", "S", ".", "n/a", True):
            self.assertIsNone(sources.number(empty))

    def test_quarters_out_of_year_to_date(self):
        facts = [
            {
                "start": "2025-01-01",
                "end": "2025-03-31",
                "val": 10,
                "filed": "2025-05-01",
            },
            {
                "start": "2025-01-01",
                "end": "2025-06-30",
                "val": 25,
                "filed": "2025-08-01",
            },
            {
                "start": "2025-01-01",
                "end": "2025-09-30",
                "val": 45,
                "filed": "2025-11-01",
            },
            {
                "start": "2025-01-01",
                "end": "2025-12-31",
                "val": 70,
                "filed": "2026-02-01",
            },
            {
                "start": "2025-07-01",
                "end": "2025-09-30",
                "val": 21,
                "filed": "2026-11-01",
            },
            {"end": "2025-12-31", "val": 999, "filed": "2026-02-01"},
        ]
        self.assertEqual(
            sources.quarters(facts),
            {"2025-Q1": 10, "2025-Q2": 15, "2025-Q3": 21, "2025-Q4": 25},
        )

    def test_a_gap_makes_no_quarter(self):
        facts = [
            {"start": "2025-01-01", "end": "2025-03-31", "val": 10, "filed": "a"},
            {"start": "2025-01-01", "end": "2025-12-31", "val": 70, "filed": "b"},
        ]
        self.assertEqual(sources.quarters(facts), {"2025-Q1": 10})

    def test_rolling(self):
        points = [("2026-01", 1), ("2026-02", 2), ("2026-03", 3)]
        self.assertEqual(sources.rolling(points, 2), [("2026-02", 3), ("2026-03", 5)])

    def test_a_gap_gives_no_sum(self):
        points = [("2026-01", 1), ("2026-02", 1), ("2026-04", 1), ("2026-05", 1)]
        self.assertEqual(sources.rolling(points, 2), [("2026-02", 2), ("2026-05", 2)])
        self.assertEqual(
            sources.rolling([("2025-Q4", 1), ("2026-Q1", 2)], 2), [("2026-Q1", 3)]
        )

    def test_a_late_reporter_stays_out_of_the_diagram(self):
        rows = [("2026-10", Link("a", "b", 5)), ("2026-08", Link("c", "b", 9))]
        period, links, note = sources.one_period(rows)
        self.assertEqual((period, [x.source for x in links]), ("2026-10", ["a"]))
        self.assertIn("c → b", note)

    def test_the_running_month_is_left_out(self):
        running = f"{date.today():%Y-%m}"
        found = sources._by_month({"x": {"2020-01": [1.0, 2.0], running: [9.0]}})
        self.assertEqual(found, {"x": [("2020-01", 1.5)]})


class Budget(unittest.TestCase):
    def flow(self, hole: str = ""):
        rows = [
            {
                "record_date": f"2026-{m:02d}-28",
                "record_type_cd": kind,
                "data_type_cd": "D",
                "classification_desc": f"{kind} {n}",
                "current_month_rcpt_outly_amt": "null"
                if hole == f"{kind} {n}" and m == 12
                else str(amount * 1e9),
            }
            for kind, amount in (("RSG", 1), ("F", 2))
            for n in range(10)
            for m in range(1, 13)
        ]
        answer = json.dumps({"data": rows}).encode()
        return sources.us_budget(lambda url: answer).flows[0]

    def test_the_deficit_is_spending_less_receipts(self):
        last = self.flow().links[-1]
        self.assertIn("ขาดดุล", last.source)
        self.assertAlmostEqual(last.value, 10 * 12 * 2 - 10 * 12)

    def test_no_deficit_when_a_line_is_missing(self):
        flow = self.flow(hole="RSG 3")
        self.assertFalse(any("ขาดดุล" in x.source for x in flow.links))
        self.assertIn("RSG 3", flow.note)


class Change(unittest.TestCase):
    def test_per_cent_and_points(self):
        m = analysis.measure(line("a", [100.0] * 12 + [110.0] * 12))
        self.assertEqual((m["change"], m["change_unit"]), (10.0, "%"))
        m = analysis.measure(line("a", [20.0] * 12 + [25.0] * 12, unit="% ของธุรกิจ"))
        self.assertEqual((m["change"], m["change_unit"]), (5.0, "จุด"))
        m = analysis.measure(line("a", [-5.0] * 12 + [5.0] * 12, unit="พันล้าน USD"))
        self.assertEqual((m["change"], m["change_unit"]), (10.0, "พันล้าน USD"))

    def test_unusual_needs_history(self):
        self.assertIsNone(analysis.measure(line("a", [100.0] * 24))["unusual"])
        steady = [100 * 1.02 ** (i / 12) * (1 + 0.002 * (i % 5)) for i in range(72)]
        jump = [*steady[:-1], steady[-1] * 1.5]
        self.assertGreater(analysis.measure(line("a", jump))["unusual"], 5)

    def test_missing_year_gives_no_change(self):
        s = line("a", [1.0] * 24)
        s.points = [p for p in s.points if p[0] != "2025-12"]
        self.assertIsNone(analysis.measure(s)["change"])

    def test_merger_is_a_break(self):
        points = [(f"{2022 + i // 4}-Q{i % 4 + 1}", 100.0 + i) for i in range(19)]
        base = line("r", [1, 2], freq="Q", tags=["revenue"])
        base.points = points
        self.assertFalse(analysis.has_break(base))
        base.points = [*points[:-1], (points[-1][0], 230.0)]
        self.assertTrue(analysis.has_break(base))

    def test_old_series_lose_confidence(self):
        s = line("a", [1.0] * 24)
        self.assertEqual(analysis.confidence(s, 0.9, TODAY), 0.9)
        self.assertEqual(analysis.confidence(s, 0.9, date(2028, 1, 1)), 0.45)
        s.status = "estimated"
        self.assertEqual(analysis.confidence(s, 0.9, TODAY), 0.72)


def case(**kw) -> dict:
    signal = {"series": "ai", "expect": "up"}
    base = {
        "id": "c",
        "title": "t",
        "subject": "s",
        "hypotheses": [{"id": "h", "name": "n", "signals": [signal]}],
    }
    return {**base, **kw}


class Attribution(unittest.TestCase):
    def setUp(self):
        self.fell = line("s", [100.0] * 12 + [80.0] * 12)
        self.rose = line("ai", [10.0] * 12 + [20.0] * 12)

    def judge(self, c: dict, *more: Series) -> dict:
        return analysis.attribution([c], *study(self.fell, self.rose, *more))[0]

    def test_support_is_capped_and_a_rest_remains(self):
        r = self.judge(case())
        h = r["hypotheses"][0]
        self.assertEqual(
            (r["state"], h["verdict"], h["score"]), ("down", "supported", 1)
        )
        self.assertLessEqual(h["confidence"], analysis.HYPOTHESIS_CAP)
        self.assertTrue(r["unidentified"])

    def test_contradiction(self):
        c = case()
        c["hypotheses"][0]["signals"][0]["expect"] = "down"
        self.assertEqual(self.judge(c)["hypotheses"][0]["verdict"], "contradicted")

    def test_same_follows_the_subject(self):
        c = case()
        c["hypotheses"][0]["signals"][0]["expect"] = "opposite"
        self.assertEqual(self.judge(c)["hypotheses"][0]["verdict"], "supported")

    def test_no_data_is_said(self):
        c = case(hypotheses=[{"id": "h", "name": "n", "no_data": "why"}])
        self.assertEqual(self.judge(c)["hypotheses"][0]["verdict"], "untestable")
        c = case()
        c["hypotheses"][0]["signals"][0]["series"] = "gone"
        self.assertEqual(self.judge(c)["hypotheses"][0]["verdict"], "untestable")
        self.assertEqual(self.judge(case(subject="gone"))["state"], "no-data")

    def test_evidence_from_before_the_change_does_not_count(self):
        self.rose.points = self.rose.points[:-6]
        h = self.judge(case())["hypotheses"][0]
        self.assertEqual(h["signals"][0]["result"], "too-old")
        self.assertEqual((h["verdict"], h["confidence"]), ("untestable", 0))

    def test_ceiling_is_an_estimate_and_never_over_all(self):
        c = case()
        c["hypotheses"][0]["receivers"] = ["r"]
        small = line("r", [10.0] * 12 + [15.0] * 12)
        self.assertEqual(
            self.judge(c, small)["hypotheses"][0]["ceiling"],
            {"receivers": ["r"], "share": 25.0, "status": "estimated"},
        )
        large = line("r", [10.0] * 12 + [900.0] * 12)
        self.assertEqual(self.judge(c, large)["hypotheses"][0]["ceiling"]["share"], 100)

    def test_hardly_any_change_has_no_cause(self):
        self.fell = line("s", [100.0] * 12 + [99.5] * 12)
        c = case()
        c["hypotheses"][0]["receivers"] = ["ai"]
        r = self.judge(c)
        self.assertTrue(r["small"])
        h = r["hypotheses"][0]
        self.assertEqual((h["verdict"], h["ceiling"]), ("undecided", None))

    def test_a_receiver_that_did_not_count_is_not_named(self):
        c = case()
        c["hypotheses"][0]["receivers"] = ["ai", "gone"]
        self.assertEqual(self.judge(c)["hypotheses"][0]["ceiling"]["receivers"], ["ai"])

    def test_nothing_left_so_no_ceiling(self):
        self.fell = line("s", [80.0] * 12 + [100.0] * 12)
        c = case()
        c["hypotheses"][0]["receivers"] = ["ai"]
        self.assertIsNone(self.judge(c)["hypotheses"][0]["ceiling"])

    def test_parts_are_arithmetic_with_a_rest(self):
        a = line("a", [60.0] * 12 + [45.0] * 12)
        b = line("b", [40.0] * 12 + [36.0] * 12)
        parts = self.judge(case(parts=["a", "b"]), a, b)["parts"]
        self.assertEqual((parts["total"], parts["rest"]), (-20, -1))
        self.assertEqual([r["change"] for r in parts["rows"]], [-15, -4])
        self.assertIsNone(self.judge(case(parts=["a", "gone"]), a)["parts"])


class Rotation(unittest.TestCase):
    def rows(self, *series: Series, today: date = TODAY) -> dict:
        by_id = {s.id: s for s in series}
        found = {k: analysis.measure(s) for k, s in by_id.items()}
        rows = analysis.asset_rotation(found, by_id, today)
        return {r["asset"]: r for r in rows}

    def flow(self, sid: str, before: float, now: float) -> Series:
        return line(
            sid, [before] * 12 + [now] * 12, kind="flow", unit="พันล้าน USD ใน 12 เดือน"
        )

    def test_every_direction_names_its_buyer(self):
        foreign = self.flow("tic-net-wld-eqty", 900, 400)
        home = self.flow("us-buy-households-stocks", 100, -50)
        row = self.rows(foreign, home)["stocks"]
        self.assertEqual(row["direction"], "mixed")
        self.assertEqual(
            [(f["who"], f["direction"]) for f in row["flows"]],
            [("ต่างชาติ", "in-less"), ("ครัวเรือนสหรัฐ", "turned-out")],
        )

    def test_building_homes_is_not_money_into_property(self):
        built = self.flow("us-housing-investment", 900, 1000)
        price = line("home-price-usa", [100.0] * 24)
        row = self.rows(built, price)["property"]
        self.assertEqual((row["direction"], row["flows"]), ("unknown", []))

    def test_oil_and_dollar_funds_and_home_loans_have_a_direction(self):
        rows = self.rows(
            self.flow("fund-flow-oil", 1, -2),
            self.flow("fund-flow-usd", 1, 2),
            self.flow("us-borrow-homes", 300, 200),
        )
        self.assertEqual(
            {k: r["direction"] for k, r in rows.items()},
            {"oil": "out", "usd": "in", "property": "in"},
        )

    def test_an_old_figure_gives_no_direction(self):
        old = self.flow("fund-flow-gold", 1, 2)
        self.assertNotIn("gold", self.rows(old, today=date(2028, 1, 1)))


class Registries(unittest.TestCase):
    def setUp(self):
        self.registry, self.cases = build.load_registries()

    def test_shipped_files(self):
        self.assertEqual(build.check_registries(self.registry, self.cases), [])

    def test_no_licence_no_reader(self):
        broken = copy.deepcopy(self.registry)
        broken["sources"][0]["licence"] = ""
        broken["sources"][1]["rights"] = "unknown"
        broken["sources"].pop()
        self.assertGreaterEqual(len(build.check_registries(broken, self.cases)), 3)

    def test_refused_hosts_are_not_reachable(self):
        fetch = http_fetch()
        for url in (
            "https://api.llama.fi/protocols",
            "https://query1.finance.yahoo.com/v8/finance/chart/AAPL",
            "https://www.upwork.com/nx/search/jobs",
            "http://api.bls.gov/x",
            "file:///etc/hosts",
        ):
            with self.assertRaises(SourceError):
                fetch(url)

    def waits(self, retry_after: str | None) -> tuple[list[float], str]:
        """What the reader waits before each try when the source is busy every time."""
        slept: list[float] = []
        headers = {"Retry-After": retry_after} if retry_after else {}
        busy = urllib.error.HTTPError("https://wikimedia.org/x", 429, "", headers, None)
        with (
            mock.patch("data_lake.economy.fetch.time.sleep", slept.append),
            mock.patch("urllib.request.OpenerDirector.open", side_effect=busy),
            self.assertRaises(SourceError) as failed,
        ):
            http_fetch()("https://wikimedia.org/x")
        return slept, str(failed.exception)

    def test_a_busy_source_gets_the_time_it_asks_for(self):
        late = "Fri, 01 Jan 2027 03:00:00 GMT"
        for asked, expected in (
            (None, [0.3, 5.0, 10.0]),
            ("2", [0.3, 5.0, 10.0]),
            ("30", [0.3, 30.0, 30.0]),
            (late, [0.3, 5.0, 10.0]),
            ("3600", [0.3]),
        ):
            with self.subTest(asked=asked):
                self.assertEqual(self.waits(asked), (expected, "HTTP 429"))


def batches() -> dict[str, sources.Batch]:
    jobs = line("us-jobs-total", [100.0 + i for i in range(48)])
    money = line("us-m2", [5.0] * 24, source="fed-h6", module="global-liquidity")
    flow = Flow("f", "bls", "n", "u", "2026-11", [Link("a", "b", 2.0)], "note")
    return {
        "bls": sources.Batch([jobs], [flow]),
        "fed-h6": sources.Batch([money], []),
    }


class Snapshot(unittest.TestCase):
    def setUp(self):
        self.registry, self.cases = build.load_registries()

    def make(self, good, previous=None):
        return build.make_snapshot(
            good, {}, self.registry, self.cases, now=NOW, previous=previous
        )

    def test_every_figure_has_source_period_and_confidence(self):
        snap = self.make(batches())
        for s in snap["series"]:
            self.assertTrue(s["source"] and s["latest"]["period"] and s["confidence"])
        self.assertEqual(len(snap["coverage"]), 16)

    def test_a_failed_source_keeps_its_last_good_series(self):
        first = self.make(batches())
        good = batches()
        del good["bls"]
        second = self.make(good, previous=first)
        state = {s["id"]: s["state"] for s in second["sources"]}
        self.assertEqual((state["bls"], state["fed-h6"]), ("stale", "ok"))
        self.assertIn("us-jobs-total", {s["id"] for s in second["series"]})
        self.assertEqual([f["id"] for f in second["flows"]], ["f"])

    def test_one_unread_series_keeps_its_last_points(self):
        first = self.make(batches())
        good = batches()
        good["bls"].series = [line("us-jobs-other", [3.0] * 24)]
        kept = {s["id"] for s in self.make(good, previous=first)["series"]}
        self.assertNotIn("us-jobs-total", kept)  # a reader that dropped it on purpose
        good["bls"].unread = {"us-jobs-total": "HTTP 429"}
        second = {s["id"]: s for s in self.make(good, previous=first)["series"]}
        before = {s["id"]: s for s in first["series"]}
        self.assertEqual(
            second["us-jobs-total"]["latest"], before["us-jobs-total"]["latest"]
        )
        self.assertIn("us-jobs-other", second)

    def test_a_failed_source_keeps_how_unusual_it_was(self):
        good = batches()
        week = date(2022, 1, 3)
        points = [
            (str(week + timedelta(days=7 * i)), 50 + (i * 7 % 11) + i / 50)
            for i in range(260)
        ]
        weekly = line("us-weekly", [1, 2], freq="W", kind="level")
        weekly.points = points
        good["bls"].series.append(weekly)
        first = self.make(good)
        before = {s["id"]: s["latest"] for s in first["series"]}
        self.assertIsNotNone(before["us-weekly"]["unusual"])
        del good["bls"]
        after = {
            s["id"]: s["latest"] for s in self.make(good, previous=first)["series"]
        }
        self.assertEqual(after["us-weekly"], before["us-weekly"])

    def test_checks_refuse_invented_flows(self):
        snap = self.make(batches())
        self.assertEqual(build.check_snapshot(snap), [])
        for change in (
            lambda s: s["flows"][0].update(source="somebody"),
            lambda s: s["flows"][0]["links"][0].update(value=0),
            lambda s: s["flows"][0]["links"][0].update(target="a"),
            lambda s: s["cases"][0].update(unidentified=""),
            lambda s: s["series"][0].update(confidence=1.2),
            lambda s: s["series"][0].update(status="guess"),
        ):
            broken = copy.deepcopy(snap)
            change(broken)
            self.assertTrue(build.check_snapshot(broken))


class Run(unittest.TestCase):
    def call(self, lake: str, readers: dict, *more: str) -> tuple[int, dict]:
        out = io.StringIO()
        registry, cases = build.load_registries()
        registry["sources"] = [s for s in registry["sources"] if s["id"] in readers]
        with (
            mock.patch.object(build, "load_registries", return_value=(registry, cases)),
            mock.patch.object(build, "COLLECTORS", readers),
            mock.patch.object(build, "check_registries", return_value=[]),
            contextlib.redirect_stdout(out),
        ):
            code = build.main(
                ["--data-lake-uri", lake, *more], fetch=lambda url, body=None: b""
            )
        return code, json.loads(out.getvalue())

    def test_second_run_writes_nothing_and_a_failure_is_named(self):
        def broken(fetch):
            raise ValueError("secret detail")

        good = {name: (lambda f, b=batch: b) for name, batch in batches().items()}
        with tempfile.TemporaryDirectory() as lake:
            code, report = self.call(lake, good)
            self.assertEqual((code, report["series_written"]), (0, 2))
            code, report = self.call(lake, {**good, "bls": broken})
            self.assertEqual((code, report["series_written"]), (1, 0))
            self.assertEqual(report["sources_down"]["bls"], "ValueError")
            self.assertNotIn("secret", json.dumps(report))

    def test_cloud_is_required_on_the_schedule(self):
        code, report = self.call("/tmp/somewhere", {}, "--require-cloud")
        self.assertEqual((code, report["error"]), (2, "LakeUriNotConfigured"))


class Readers(unittest.TestCase):
    def test_business_survey(self):
        head = ["Question ID", "Question", "Answer ID", "Answer", "202625", "202624"]
        ask = "In the last two weeks, did this business use Artificial Intelligence?"
        rows = [
            head,
            ["7", ask, "1", "Yes", "24.7%", "S"],
            ["7", ask, "2", "No", "60%", "61%"],
        ]
        found = sources._btos_lines(rows, lambda r: "x" if r[3] == "Yes" else None, 4)
        self.assertEqual(found, {"x": [("2026-12-16", 24.7)]})

    def rates(self, today: date, missing: int, why: str = "HTTP 404"):
        def fetch(url, body=None):
            year = int(url.split(".csv/")[1][:4])
            if year == missing:
                raise SourceError(why)
            return f"Date,3 Mo,10 Yr\n11/03/{year},4.0,5.0\n12/01/{year},4.0,5.0\n".encode()

        with mock.patch.object(sources, "date", wraps=date) as clock:
            clock.today.return_value = today
            return sources.us_rates(fetch).series

    def test_rates_before_the_first_trading_day_of_a_year(self):
        found = self.rates(date(2027, 1, 1), missing=2027)
        self.assertEqual({s.id for s in found}, {"us-rate-3m", "us-rate-10y"})
        self.assertEqual(found[0].points[-1][0], "2026-12")

    def test_rates_still_fail_when_the_file_should_be_there(self):
        for today, missing, why in (
            (date(2027, 1, 1), 2026, "HTTP 404"),
            (date(2027, 1, 1), 2027, "HTTP 503"),
            (date(2027, 3, 1), 2027, "HTTP 404"),
        ):
            with self.subTest(today=today, missing=missing, why=why):
                with self.assertRaises(SourceError):
                    self.rates(today, missing, why)

    def test_an_article_that_does_not_answer_is_named(self):
        year = date.today().year - 2
        items = [
            {"timestamp": f"{year + m // 12}{m % 12 + 1:02d}0100", "views": 5 + m}
            for m in range(14)
        ]

        def fetch(url, body=None):
            if "Recession" in url:
                raise SourceError("HTTP 429")
            return json.dumps({"items": items}).encode()

        found = sources.wikipedia(fetch)
        self.assertEqual(found.unread, {"attention-recession": "HTTP 429"})
        self.assertNotIn("attention-recession", {s.id for s in found.series})

    def test_labour_refusal(self):
        answer = json.dumps({"status": "REQUEST_NOT_PROCESSED"}).encode()
        with self.assertRaises(SourceError):
            sources.bls(lambda url, body=None: answer)

    def test_missing_code_fails_the_source(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            z.writestr("csv/x.csv", "date,FA153020005.Q\n2026:Q3,5\n")
        with self.assertRaises(SourceError):
            sources.fed_z1(lambda url, body=None: buffer.getvalue())

    def thai(self, url, body=None):
        self.assertEqual(url, sources.TPSO_URL)
        return json.dumps(
            [
                {"type": kind, "commodityCode": code, "year": body["year"],
                 "month": m, "yearBase": base, "index": 100 + m}
                for code in sources.TPSO_GROUPS
                for kind, base, m in (("TG", 2566, 1), ("TG", 2566, 2), ("SS", 2566, 3), ("TG", 2562, 4))
            ]
        ).encode()  # fmt: skip

    def test_thai_prices_use_our_calendar_and_one_base_year(self):
        found = sources.thai_prices(self.thai).series
        self.assertEqual(len(found), len(sources.TPSO_GROUPS))
        self.assertTrue(all(s.entity == "THA" and s.source == "tpso" for s in found))
        self.assertEqual({p[-2:] for p, _ in found[0].points}, {"01", "02"})
        year = date.today().year
        self.assertEqual(found[0].points[0][0], f"{year - sources.TPSO_YEARS}-01")
        self.assertTrue(found[0].points[-1][0] <= f"{year}-02")
        self.assertIn((f"{year - 1}-02", 102.0), found[0].points)

    def test_thai_prices_need_every_group(self):
        def short(url, body=None):
            rows = json.loads(self.thai(url, body))
            return json.dumps(
                [r for r in rows if r["commodityCode"] != "12000"]
            ).encode()

        with self.assertRaises(SourceError):
            sources.thai_prices(short)
        with self.assertRaises(SourceError):
            sources.thai_prices(lambda url, body=None: b'{"message": "x"}')

    def fund(
        self, cik_of: int = 1327068, name: str = "oil", **tags: float
    ) -> list[sources.Series]:
        """One fund with these figures in every quarter; every other company files revenue only."""
        ends = [("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30")]

        def facts(fetch, cik):
            wanted = tags if cik == cik_of else {sources.REVENUE_TAGS[0]: 1e9}
            return {
                tag: [
                    {
                        "start": f"{y}-{a}",
                        "end": f"{y}-{b}",
                        "val": v,
                        "filed": f"{y}-12-01",
                    }
                    for y in (2023, 2024, 2025)
                    for a, b in ends
                ]
                for tag, v in wanted.items()
            }

        with mock.patch.object(sources, "_facts", facts):
            found = sources.sec(lambda url, body=None: b"").series
        return [s for s in found if s.id == f"fund-flow-{name}"]

    def test_partnership_fund_is_money_in_less_money_out(self):
        (oil,) = self.fund(
            PartnersCapitalAccountContributions=5e9,
            PartnersCapitalAccountRedemptions=7e9,
        )
        self.assertEqual({v for _, v in oil.points}, {-2.0})
        self.assertIn("สัญญาล่วงหน้า", oil.note)

    def test_the_earlier_tag_wins(self):
        (oil,) = self.fund(
            StockIssuedDuringPeriodValueNewIssues=4e9,
            PartnersCapitalAccountContributions=9e9,
            StockRepurchasedAndRetiredDuringPeriodValue=1e9,
            PaymentsForRepurchaseOfCommonStock=8e9,
        )
        self.assertEqual({v for _, v in oil.points}, {3.0})

    def test_dollar_fund_files_redemptions_as_cash(self):
        (usd,) = self.fund(
            1383151,
            "usd",
            StockIssuedDuringPeriodValueNewIssues=2e9,
            PaymentsForRepurchaseOfCommonStock=3e9,
        )
        self.assertEqual({v for _, v in usd.points}, {-1.0})

    def test_money_in_alone_is_no_flow(self):
        self.assertEqual(self.fund(PartnersCapitalAccountContributions=5e9), [])
        cash = {
            "PaymentsForRepurchaseOfCommonStock": 1e9
        }  # only the dollar fund files so
        self.assertEqual(self.fund(PartnersCapitalAccountContributions=5e9, **cash), [])

    def test_net_position(self):
        row = {"l": "30", "s": "10", "open_interest_all": "200"}
        self.assertEqual(sources._net_share(row, "l", "s"), 10)
        self.assertIsNone(sources._net_share({}, "l", "s"))


if __name__ == "__main__":
    unittest.main()
