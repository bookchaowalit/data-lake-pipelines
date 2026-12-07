#!/usr/bin/env python3
"""Offline tests for the cloud cost capture (spec: docs/specs/cloud-costs.md)."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake.cloud_costs import (  # noqa: E402
    StateError,
    capture,
    main,
    provider_rows,
    railway_project_rows,
)

TODAY = datetime(2026, 12, 8, 2, 0, tzinfo=UTC)


def result(day: str, *, railway_error: bool = False) -> dict:
    railway = (
        {"provider": "railway", "error": "The read operation timed out", "problems": []}
        if railway_error
        else {
            "provider": "railway",
            "plan": "PRO",
            "spent_usd": 21.03,
            "projected_usd": 21.58,
            "budget_usd": 35.0,
            "usage_limit_usd": 50,
            "period_end": "2026-12-08",
            "projects": [
                {"project": "book-job-data", "spent_usd": 2.15, "projected_usd": 2.21},
                {"project": "ci-runners", "spent_usd": 1.71, "projected_usd": 1.76},
            ],
            "other_projects_usd": 0.0,
            "computed_usd": 21.0,
            "problems": [],
        }
    )
    return {
        "schema_version": "solo-empire.cloud-cost-check.v1",
        "checked_at": f"{day}T01:30:00+00:00",
        "ok": not railway_error,
        "failed": ["lookup:railway"] if railway_error else [],
        "projected_month_usd": 22.54,
        "providers": [
            railway,
            {
                "provider": "cloudflare",
                "subscriptions": 3,
                "paid_subscriptions": [],
                "r2_estimate_usd": 0.96,
                "budget_usd": 3.0,
                "problems": [],
            },
            {"provider": "vercel", "plan": "hobby", "charged": False, "problems": []},
            {
                "provider": "neon",
                "plans": {"Chaowalit": "free"},
                "problems": ["x is on plan launch"],
            },
        ],
        "not_checked": ["render"],
    }


class CloudCostsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.state = base / "state"
        self.state.mkdir()
        self.lake = str(base / "lake")

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, day: str, data: dict | str) -> None:
        text = data if isinstance(data, str) else json.dumps(data)
        (self.state / f"{day}.json").write_text(text)

    def test_rows(self):
        rows = provider_rows(result("2026-12-07"))
        self.assertEqual(
            [r["provider"] for r in rows], ["railway", "cloudflare", "vercel", "neon"]
        )
        self.assertEqual(rows[0]["id"], "2026-12-07:railway")
        self.assertEqual(rows[0]["spent_usd"], 21.03)
        self.assertIsNone(rows[1]["spent_usd"])
        self.assertEqual(rows[1]["r2_estimate_usd"], 0.96)
        self.assertEqual(rows[3]["problems"], 1)
        self.assertNotIn("projects", rows[0])
        projects = railway_project_rows(result("2026-12-07"))
        self.assertEqual(
            projects[0],
            {
                "id": "2026-12-07:book-job-data",
                "date": "2026-12-07",
                "checked_at": "2026-12-07T01:30:00+00:00",
                "project": "book-job-data",
                "spent_usd": 2.15,
                "projected_usd": 2.21,
                "period_end": "2026-12-08",
            },
        )

    def test_failed_lookup_lands_a_row_without_projects(self):
        bad = result("2026-12-07", railway_error=True)
        self.assertTrue(provider_rows(bad)[0]["lookup_failed"])
        self.assertEqual(railway_project_rows(bad), [])

    def test_capture_window_and_rerun_writes_nothing(self):
        for day in ("2026-12-01", "2026-12-06", "2026-12-07", "2026-12-08"):
            self.write(day, result(day))
        first = capture(self.state, self.lake, days=3, today=TODAY)
        self.assertEqual(first["days"], 3)  # 12-01 is outside the window
        self.assertEqual(first["datasets"]["cloud_cost_daily"]["records"], 12)
        self.assertEqual(first["datasets"]["railway_project_cost_daily"]["records"], 6)
        self.assertTrue(first["datasets"]["cloud_cost_daily"]["new"])
        again = capture(self.state, self.lake, days=3, today=TODAY)
        self.assertFalse(again["datasets"]["cloud_cost_daily"]["new"])
        self.assertFalse(again["datasets"]["railway_project_cost_daily"]["new"])

    def test_unreadable_or_foreign_file_fails(self):
        self.write("2026-12-08", "{not json")
        with self.assertRaises(StateError):
            capture(self.state, self.lake, today=TODAY)
        self.write("2026-12-08", {"schema_version": "other"})
        with self.assertRaises(StateError):
            capture(self.state, self.lake, today=TODAY)

    def run_main(self, *argv: str) -> tuple[int, dict]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = main(list(argv))
        return code, json.loads(buf.getvalue())

    def test_main_errors(self):
        code, out = self.run_main(
            "--state-dir",
            str(self.state),
            "--data-lake-uri",
            self.lake,
            "--require-cloud",
        )
        self.assertEqual((code, out["error"]), (2, "LakeUriNotConfigured"))
        code, out = self.run_main(
            "--state-dir", str(self.state), "--data-lake-uri", self.lake
        )
        self.assertEqual((code, out["error"]), (2, "NoResults"))
        self.write("2026-12-08", "{not json")
        code, out = self.run_main(
            "--state-dir",
            str(self.state),
            "--data-lake-uri",
            self.lake,
            "--days",
            "4000",
        )
        self.assertEqual((code, out["error"]), (2, "StateError"))

    def test_main_dry_run(self):
        self.write(
            datetime.now(UTC).date().isoformat(),
            result(datetime.now(UTC).date().isoformat()),
        )
        code, out = self.run_main(
            "--state-dir", str(self.state), "--data-lake-uri", self.lake, "--dry-run"
        )
        self.assertEqual(code, 0)
        self.assertEqual(out["datasets"]["cloud_cost_daily"]["records"], 4)
        self.assertFalse(Path(self.lake).exists())


if __name__ == "__main__":
    unittest.main()
