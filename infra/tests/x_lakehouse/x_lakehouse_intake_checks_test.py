#!/usr/bin/env python3
"""Intake sanity checks (intake_checks.py): sender clock, missing or thin bot runs, zone-less stamps.

Offline: rows are tuples as the inbox query returns them. Spec: docs/specs/x-intake-checks.md.
"""

from __future__ import annotations

import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from x_lakehouse import intake_checks as ic  # noqa: E402
from x_lakehouse import scheduled  # noqa: E402
from x_lakehouse.config import Config  # noqa: E402

ICT = timezone(timedelta(hours=7))


def at(day: int, h: int, m: int = 0) -> datetime:
    return datetime(2026, 11, day, h, m, tzinfo=ICT)


def feed(run: str, n: int, stamp: str, received: datetime, dataset: str = "x_feed") -> list[tuple]:
    return [(run, dataset, stamp, received)] * n


NO_FAMILIES = ic.Settings(families={})  # for rows built without a query_id


class FutureStampTests(unittest.TestCase):
    def test_a_run_stamped_after_its_arrival_is_reported_once_per_run_and_dataset(self):
        # run1125e reached the inbox at 19:01 ICT and stamped 21:00 (UTC+9 clock).
        rows = feed("run1125e", 166, "2026-11-25 21:00", at(25, 19, 1))
        out = ic.evaluate(rows, at(25, 22, 22))
        self.assertEqual(out["issues"][0], "intake run1125e x_feed: 166 rows stamped up to 119 min after arrival "
                                           "(sender clock?)")
        self.assertEqual(out["future_rows"], 166)

    def test_stamps_before_arrival_or_within_the_tolerance_pass(self):
        rows = (feed("run1125m", 85, "2026-11-25 08:00", at(25, 8, 2))
                + feed("run1125m", 3, "2026-11-25T08:05:00+07:00", at(25, 8, 2), dataset="x_news"))
        self.assertEqual(ic.evaluate(rows, at(25, 8, 23))["future_rows"], 0)

    def test_rows_received_before_the_lookback_are_not_reported_again(self):
        rows = feed("run1125e", 166, "2026-11-25 21:00", at(25, 19, 1))
        self.assertEqual(ic.evaluate(rows, at(26, 8, 23))["future_rows"], 0)

    def test_zone_offsets_are_honoured(self):
        rows = feed("r", 1, "2026-11-25T12:00:00Z", at(25, 19, 1))  # 19:00 ICT: before arrival
        self.assertEqual(ic.evaluate(rows, at(25, 22, 0))["future_rows"], 0)


class MissingRunTests(unittest.TestCase):
    def test_the_thin_morning_run_of_2026_11_24_is_reported(self):
        rows = feed("run1124m", 84, "2026-11-24 07:58", at(24, 7, 59))
        out = ic.evaluate(rows, at(24, 8, 24))
        self.assertIn("intake 2026-11-24 06:00-08:15: x_feed 84 rows (< 100)", out["issues"])

    def test_a_missing_evening_run_is_reported_at_the_night_cron(self):
        out = ic.evaluate([], at(25, 22, 22))
        self.assertEqual(out["issues"], ["intake 2026-11-25 18:00-20:30: no x_feed run"])

    def test_a_normal_day_has_no_issue_and_each_window_is_checked_once(self):
        rows = feed("run1125m", 386, "2026-11-25 08:00", at(25, 8, 2))
        self.assertEqual(ic.evaluate(rows, at(25, 8, 23), NO_FAMILIES)["issues"], [])
        self.assertEqual(ic.evaluate([], at(25, 16, 26))["windows"], [])  # 08:15 closed 8 h ago: not again
        self.assertEqual([w["window"] for w in ic.evaluate([], at(26, 8, 23))["windows"]], ["2026-11-26 06:00-08:15"])

    def test_windows_and_floor_come_from_the_config(self):
        cfg = Config(env={"X_LAKE_INTAKE_WINDOWS": "07:00-07:30", "X_LAKE_INTAKE_MIN_ROWS": "10"})
        s = ic.Settings.from_cfg(cfg)
        out = ic.evaluate(feed("r", 9, "2026-11-25 07:10", at(25, 7, 10)), at(25, 8, 0), s)
        self.assertEqual(out["issues"], ["intake 2026-11-25 07:00-07:30: x_feed 9 rows (< 10)"])


def searches(received: datetime, **counts: int) -> list[tuple]:
    """x_feed rows by kind of search, e.g. K=1710 for 1,710 rows of keyword searches."""
    return [("run", "x_feed", "2026-11-25 07:00", received, f"{f}{i % 60}") for f, n in counts.items() for i in range(n)]


class FamilyTests(unittest.TestCase):
    def test_a_morning_without_the_keyword_searches_is_reported(self):
        # The counts of 2026-12-30: 640 rows passed the row floor with no keyword search among them.
        out = ic.evaluate(searches(at(25, 7, 58), A=408, X=97, T=42, L=93), at(25, 8, 24))
        self.assertEqual(out["issues"], ["intake 2026-11-25 06:00-08:15: keyword searches 0 rows (< 800)"])
        self.assertEqual(out["windows"][0]["families"], {"K": 0, "A": 408, "X": 97, "T": 42})

    def test_a_cut_short_keyword_set_is_reported(self):
        out = ic.evaluate(searches(at(25, 7, 58), K=394, A=423, X=95, T=49), at(25, 8, 24))
        self.assertEqual(out["issues"], ["intake 2026-11-25 06:00-08:15: keyword searches 394 rows (< 800)"])

    def test_healthy_runs_pass_and_each_window_has_its_own_floors(self):
        self.assertEqual(ic.evaluate(searches(at(25, 7, 58), K=1125, A=383, X=97, T=41), at(25, 8, 24))["issues"], [])
        self.assertEqual(ic.evaluate(searches(at(25, 18, 46), K=175, A=232, T=29), at(25, 22, 22))["issues"], [])

    def test_no_run_is_one_line_only(self):
        self.assertEqual(ic.evaluate([], at(25, 8, 24))["issues"], ["intake 2026-11-25 06:00-08:15: no x_feed run"])

    def test_floors_come_from_the_config_and_off_skips_them(self):
        rows = searches(at(25, 7, 58), A=200)
        for raw, issues in (("06:00=A:300", ["intake 2026-11-25 06:00-08:15: account searches 200 rows (< 300)"]),
                            ("off", [])):
            s = ic.Settings.from_cfg(Config(env={"X_LAKE_INTAKE_FAMILIES": raw}))
            self.assertEqual(ic.evaluate(rows, at(25, 8, 24), s)["issues"], issues)


class StaleDatasetTests(unittest.TestCase):
    def test_reported_on_two_mornings_when_the_limit_passes_then_weekly(self):
        last, hits = date(2026, 12, 17), []
        for n in range(18):
            day = last + timedelta(days=n)
            if ic.stale_issues({"x_bookmarks": last}, day, {"x_bookmarks": 3}):
                hits.append(n)
        self.assertEqual(hits, [3, 4, 10, 11, 17])
        self.assertEqual(ic.stale_issues({"x_bookmarks": last}, date(2026, 12, 20), {"x_bookmarks": 3}),
                         ["intake x_bookmarks: no new data since 2026-12-17"])

    def test_a_dataset_that_never_landed_is_not_stale(self):
        self.assertEqual(ic.stale_issues({"x_news": None}, date(2026, 12, 20), {"x_news": 2}), [])

    def test_reads_partition_names_after_the_morning_window_only(self):
        class Lake:
            def list(self, prefix):
                root = prefix.rstrip("/")  # an unpublished part and a future date do not count as new data
                return [f"{root}/date=2026-11-{d}/part-0001.parquet" for d in (20, 22, 27)] + [
                    f"{root}/date=2026-11-24/part-0001.parquet.tmp"]

        s = ic.Settings.from_cfg(Config(env={"X_LAKE_INTAKE_STALE_DAYS": "x_bookmarks:3"}))
        self.assertEqual(ic.check_stale(Lake(), "", at(25, 8, 24), s),
                         ["intake x_bookmarks: no new data since 2026-11-22"])
        self.assertEqual(ic.check_stale(Lake(), "", at(25, 22, 22), s), [])


class NaiveStampTests(unittest.TestCase):
    def test_zone_less_stamps_are_counted_not_alerted(self):
        rows = (feed("r", 100, "2026-11-25 08:00", at(25, 8, 2))
                + feed("r", 1, "2026-11-25T07:40:26+07:00", at(25, 8, 2), dataset="x_news"))
        out = ic.evaluate(rows, at(25, 12, 0), NO_FAMILIES)
        self.assertEqual(out["naive"], {"x_feed": 100})
        self.assertEqual(out["issues"], [])


class CronHookTests(unittest.TestCase):
    def test_issues_reach_the_ops_alert(self):
        lines = scheduled._issues([{"event": "intake_checks", "issues": ["intake r x_feed: 1 rows stamped up to 9 "
                                                                         "min after arrival (sender clock?)"]}])
        self.assertEqual(lines, ["intake r x_feed: 1 rows stamped up to 9 min after arrival (sender clock?)"])

    def test_a_failing_check_is_one_error_line_and_off_skips_it(self):
        self.assertEqual(scheduled._issues([{"event": "intake_checks", "status": "error", "error": "OperationalError: x"}]),
                         ["intake_checks: error OperationalError"])

        class Boom:
            def cursor(self):
                raise RuntimeError("no db")

        scheduled._EVENTS.clear()
        scheduled._intake_checks(Config(env={}), Boom(), at(25, 8, 23))
        self.assertEqual(scheduled._EVENTS[-1]["status"], "error")
        scheduled._EVENTS.clear()
        scheduled._intake_checks(Config(env={"X_LAKE_INTAKE_CHECKS": "off"}), Boom(), at(25, 8, 23))
        self.assertEqual(scheduled._EVENTS, [])

    def test_a_storage_error_keeps_the_inbox_issues(self):
        class Lake:
            def list(self, prefix):
                raise OSError("no storage")

        scheduled._EVENTS.clear()
        with mock.patch.object(ic, "check", return_value={"issues": ["intake w: no x_feed run"]}):
            scheduled._intake_checks(Config(env={}), None, at(25, 8, 24), Lake(), "")
        self.assertEqual(scheduled._issues(scheduled._EVENTS), ["intake w: no x_feed run", "intake_checks: error OSError"])
        scheduled._EVENTS.clear()


if __name__ == "__main__":
    unittest.main()
