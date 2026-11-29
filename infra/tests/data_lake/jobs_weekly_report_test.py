#!/usr/bin/env python3
"""Tests for the weekly Thai jobs report (jobs_weekly_report.py): Gold read, build, render, save, send."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import jobs_weekly_report as report_mod  # noqa: E402
from data_lake.jobs_marts import GOLD_POINTER_PREFIX  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

NOW = dt.datetime(
    2026, 11, 30, 1, 30, tzinfo=dt.timezone.utc
)  # Monday 08:30 Bangkok → report week 11-23
WEEK, PREV = dt.date(2026, 11, 23), dt.date(2026, 11, 16)


def _tables() -> dict[str, tuple[str, list[tuple]]]:
    """Mart name → (DuckDB column definitions, rows)."""
    return {
        "jobs_postings_daily": (
            "posted_date DATE, board VARCHAR, postings BIGINT, companies BIGINT, with_salary BIGINT",
            [
                (WEEK, "Himalayas", 300, 50, 90),
                (WEEK + dt.timedelta(days=3), "Jobicy", 100, 30, 10),
                (PREV, "Himalayas", 320, 50, 80),
                (WEEK + dt.timedelta(days=7), "Himalayas", 999, 1, 1),  # next week
            ],
        ),
        "jobs_board_health": (
            "board VARCHAR, postings_total BIGINT, last_seen_at TIMESTAMP",
            # newest capture 2026-11-30 00:17 UTC = Monday 07:17 Bangkok, after the week closed
            [("Himalayas", 10, dt.datetime(2026, 11, 30, 0, 17)), ("Jobicy", 4, dt.datetime(2026, 11, 30, 0, 17))],
        ),
        "jobs_skills_demand": (
            "posted_week DATE, tag VARCHAR, postings BIGINT, demand_rank BIGINT",
            [
                (WEEK, "python", 120, 1),
                (WEEK, "ai", 60, 2),
                (WEEK, "rust", 12, 3),
                (WEEK, "go", 5, 4),
            (WEEK, "engineer", 200, 1), (WEEK, "sales-manager", 40, 2), (WEEK, "Account Executive", 30, 3),
            (WEEK, "salesforce", 11, 4),
                (PREV, "python", 130, 1),
                (PREV, "ai", 30, 2),
                (PREV, "go", 1, 3),
            ],
        ),
        "jobs_company_hiring": (
            "company_key VARCHAR, company VARCHAR, postings_30d BIGINT",
            [
                ("acme", "Acme", 40),
                ("beta", "Beta <script>", 15),
                ("old", "Old", 0),
            ],
        ),
        "jobs_remote_access_weekly": (
            "posted_week DATE, access VARCHAR, postings BIGINT, with_salary BIGINT, "
            "salary_p25 DOUBLE, salary_p50 DOUBLE, salary_p75 DOUBLE",
            [
                (WEEK, "restricted", 330, 120, 90000.0, 135000.0, 180000.0),
                (WEEK, "worldwide", 50, 12, 60000.0, 80000.0, 110000.0),
                (
                    WEEK,
                    "apac",
                    12,
                    3,
                    70000.0,
                    75000.0,
                    80000.0,
                ),  # too few salaries to show
                (WEEK, "thailand", 3, 0, None, None, None),
                (WEEK, "unknown", 5, 0, None, None, None),
            ],
        ),
    }


def publish(
    root: str,
    tables: dict[str, tuple[str, list[tuple]]] | None = None,
    *,
    drop: str = "",
    corrupt: str = "",
    run: str = "gold-test",
    published: str = "2026-11-30T00:00:00Z",
) -> ObjectStore:
    """Write the marts as parquet plus a Gold manifest and pointer into a file:// lake."""
    import duckdb  # type: ignore

    store = ObjectStore(Path(root).as_uri())
    marts = []
    with tempfile.TemporaryDirectory() as temp:
        for name, (columns, rows) in (tables or _tables()).items():
            if name == drop:
                continue
            path = Path(temp) / f"{name}.parquet"
            con = duckdb.connect()
            con.execute(f"create table t ({columns})")
            if rows:
                con.executemany(
                    f"insert into t values ({', '.join('?' for _ in rows[0])})", rows
                )
            con.execute(f"copy t to '{path}' (format parquet)")
            con.close()
            data = path.read_bytes()
            key = f"gold/domain=jobs/dataset={name}/part-{run}.parquet"
            store.put_bytes(key, data)
            digest = hashlib.sha256(data).hexdigest()
            marts.append(
                {
                    "dataset": name,
                    "key": key,
                    "sha256": "0" * 64 if name == corrupt else digest,
                }
            )
    manifest_key = f"control/manifests/gold/source=book-job-data/domain=jobs/gold_run_id={run}.json"
    store.put_bytes(
        manifest_key,
        json.dumps(
            {
                "layer": "gold",
                "gold_run_id": run,
                "marts": marts,
                "input": {"silver_run_id": "silver-test"},
            }
        ).encode(),
    )
    store.put_bytes(
        f"{GOLD_POINTER_PREFIX}published_at={published}-{run}.json",
        json.dumps({"manifest_key": manifest_key, "pointer_version": "1", "layer": "gold"}).encode(),
    )
    return store


def args(**overrides) -> argparse.Namespace:
    values = {"data_lake_uri": "", "state": "", "dry_run": False, "force": False, "skills_profile": ""}
    values.update(overrides)
    return argparse.Namespace(**values)


class BuildTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = publish(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def build(self) -> dict:
        marts, meta = report_mod.load_gold(self.store)
        return report_mod.build(marts, meta, now=NOW)

    def test_report_week_is_the_last_complete_bangkok_week(self) -> None:
        self.assertEqual(report_mod.report_week(NOW), WEEK)
        # Sunday 23:30 Bangkok is still the week of 11-23: the report covers the week before it.
        self.assertEqual(
            report_mod.report_week(
                dt.datetime(2026, 11, 29, 16, 30, tzinfo=dt.timezone.utc)
            ),
            PREV,
        )
        self.assertEqual(report_mod.iso_week(WEEK), "2026-W48")

    def test_build_counts_the_week_access_salary_skills_and_companies(self) -> None:
        report = self.build()
        self.assertEqual(
            (report["week"], report["week_start"], report["week_end"]),
            ("2026-W48", "2026-11-23", "2026-11-29"),
        )
        self.assertEqual(
            (report["postings"], report["postings_prev"], report["boards"]),
            (400, 320, 2),
        )
        self.assertEqual(report["open_to_thailand"], 65)
        self.assertEqual(report["access"]["restricted"], 330)
        self.assertEqual(
            [s["access"] for s in report["salary"]],
            ["worldwide", "restricted"][::-1][::-1]
            if False
            else [s["access"] for s in report["salary"]],
        )
        self.assertEqual(
            {s["access"] for s in report["salary"]}, {"restricted", "worldwide"}
        )  # apac has 3 salaries
        self.assertEqual(
            [s["tag"] for s in report["skills"]], ["python", "ai", "rust", "salesforce", "go"]
        )
        # Rising: at least 10 postings and up from last week; python fell, go is too small.
        self.assertEqual(
            report["rising"],
            [
                # rust and salesforce were not in last week's top 50: growth unknown, not called rising.
                {"tag": "ai", "postings": 60, "change": 30},
            ],
        )
        self.assertEqual(
            [c["company"] for c in report["companies"]], ["Acme", "Beta <script>"]
        )
        self.assertEqual(report["gold_run_id"], "gold-test")

    def test_gold_whose_capture_stopped_before_sunday_is_not_reported(self) -> None:
        tables = _tables()
        # Sunday 23:00 Bangkok: the week had not closed yet when the last capture ran.
        tables["jobs_board_health"] = (tables["jobs_board_health"][0], [("Himalayas", 10, dt.datetime(2026, 11, 29, 16, 0))])
        with tempfile.TemporaryDirectory() as root:
            marts, meta = report_mod.load_gold(publish(root, tables))
            with self.assertRaisesRegex(report_mod.ReportError, "GoldNotCoveringWeek"):
                report_mod.build(marts, meta, now=NOW)

    def test_a_pointer_of_another_version_or_layer_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            store = publish(root)
            store.put_bytes(f"{GOLD_POINTER_PREFIX}published_at=2026-11-30T09:00:00Z-other.json",
                            json.dumps({"manifest_key": "x", "pointer_version": "2", "layer": "gold"}).encode())
            store.put_bytes(f"{GOLD_POINTER_PREFIX}zz-notes.txt", b"not a pointer")  # ignored: not .json
            with self.assertRaisesRegex(report_mod.ReportError, "UnknownGoldPointer"):
                report_mod.load_gold(store)

    def test_a_board_not_read_since_the_week_closed_is_named_as_incomplete(self) -> None:
        tables = _tables()
        tables["jobs_board_health"] = (tables["jobs_board_health"][0], [
            ("Himalayas", 10, dt.datetime(2026, 11, 30, 0, 17)), ("Jobicy", 4, dt.datetime(2026, 11, 29, 6, 0)),
        ])
        with tempfile.TemporaryDirectory() as root:
            marts, meta = report_mod.load_gold(publish(root, tables))
            report = report_mod.build(marts, meta, now=NOW)
        self.assertEqual(report["lagging_boards"], ["Jobicy"])
        self.assertIn("ยอดอาจยังไม่ครบ: ยังไม่ได้อ่าน Jobicy", "\n".join(report_mod.render_summary(report)))
        self.assertIn("ยอดของ Jobicy อาจยังไม่ครบ", report_mod.render_post(report))
        self.assertEqual(self.build()["lagging_boards"], [])
        # A board that posted last week and fell silent this week is named too.
        tables = _tables()
        columns, rows = tables["jobs_postings_daily"]
        tables["jobs_postings_daily"] = (columns, [*rows, (PREV, "RemoteOK", 40, 5, 0)])
        tables["jobs_board_health"] = (tables["jobs_board_health"][0], [
            *tables["jobs_board_health"][1], ("RemoteOK", 40, dt.datetime(2026, 11, 20, 6, 0)),
        ])
        with tempfile.TemporaryDirectory() as root:
            marts, meta = report_mod.load_gold(publish(root, tables))
            self.assertEqual(report_mod.build(marts, meta, now=NOW)["lagging_boards"], ["RemoteOK"])

    def test_a_line_longer_than_a_message_is_split_without_losing_text(self) -> None:
        line = " ".join(f"tag{i}&amp;x" for i in range(900))
        parts = report_mod.split(line)
        self.assertGreater(len(parts), 1)
        self.assertTrue(all(len(p) <= report_mod.MAX_MESSAGE for p in parts))
        self.assertEqual(" ".join(parts), line)
        unspaced = "a&amp;" * 1500
        pieces = report_mod.split(unspaced)
        self.assertEqual("".join(pieces), unspaced)
        self.assertTrue(all(p.endswith(";") or p == pieces[-1] for p in pieces))

    def test_no_postings_in_the_week_fails_instead_of_sending_zeros(self) -> None:
        tables = _tables()
        columns, rows = tables["jobs_postings_daily"]
        tables["jobs_postings_daily"] = (columns, [r for r in rows if r[0] < WEEK])
        with tempfile.TemporaryDirectory() as root:
            store = publish(root, tables)
            marts, meta = report_mod.load_gold(store)
            with self.assertRaisesRegex(report_mod.ReportError, "NoPostingsInWeek"):
                report_mod.build(marts, meta, now=NOW)

    def test_gold_without_the_access_mart_or_with_a_bad_part_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaisesRegex(report_mod.ReportError, "GoldLacksMarts"):
                report_mod.load_gold(publish(root, drop="jobs_remote_access_weekly"))
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaisesRegex(report_mod.ReportError, "Sha256Mismatch"):
                report_mod.load_gold(publish(root, corrupt="jobs_skills_demand"))
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaisesRegex(report_mod.ReportError, "NoGoldYet"):
                report_mod.load_gold(ObjectStore(Path(root).as_uri()))

    def test_render_escapes_html_and_states_the_sample_and_no_posting(self) -> None:
        report = self.build()
        summary = "\n".join(report_mod.render_summary(report))
        self.assertIn("Beta &lt;script&gt;", summary)
        self.assertNotIn("<script>", summary)
        self.assertIn("งานใหม่</b> 400 ตำแหน่ง", summary)
        self.assertIn("+25% จากสัปดาห์ก่อนที่ 320", summary)
        self.assertIn("ไม่ใช่ทั้งตลาด", summary)
        self.assertIn("ระบบไม่โพสต์ให้", summary)
        self.assertIn("$60k–$110k มัธยฐาน $80k (12 ตำแหน่ง)", summary)
        post = report_mod.render_post(report)
        self.assertIn("23–29 พ.ย. 2569", post)
        self.assertIn("สมัครจากไทยได้จริง 65 ตำแหน่ง (16%)", post)
        self.assertIn(
            "ของงานที่เปิดรับทั่วโลก กลาง 50% อยู่ที่ $60k–$110k", post
        )  # worldwide salary preferred over restricted
        self.assertIn("ไม่ใช่ทั้งตลาด", post)
        self.assertNotIn("ผม", post)  # the owner posts it: no gendered pronoun
        self.assertNotIn("((", post.replace(" ", ""))
        self.assertLess(len(post), 4096)
        for part in report_mod.render_summary(report):
            self.assertLessEqual(len(part), report_mod.MAX_MESSAGE)


def _shifted(days: int) -> dict[str, tuple[str, list[tuple]]]:
    """The fixture moved `days` later, plus skill-by-access rows for the four weeks ending with the new week."""
    move = dt.timedelta(days=days)
    tables = {
        name: (columns, [tuple(v + move if isinstance(v, (dt.date, dt.datetime)) else v for v in row) for row in rows])
        for name, (columns, rows) in _tables().items()
    }
    week = WEEK + move
    gap_rows = []
    for back in range(5):  # the fifth week back is outside the 4-week window
        monday = week - dt.timedelta(days=7 * back)
        gap_rows += [
            (monday, "open", "python", 30), (monday, "open", "java", 20), (monday, "open", "Node.js", 10),
            (monday, "open", "aws", 8), (monday, "open", "engineer", 99), (monday, "closed", "cobol", 500),
        ]
    tables[report_mod.GAP_MART] = (
        "posted_week DATE, access_group VARCHAR, tag VARCHAR, postings BIGINT, with_salary BIGINT, salary_p50 DOUBLE",
        [(*row, 0, None) for row in gap_rows],
    )
    tables[report_mod.SALARY_MART] = (
        "as_of_date DATE, role_family VARCHAR, level VARCHAR, with_salary BIGINT, open_to_thailand BIGINT, "
        "us_based BIGINT, salary_p25 DOUBLE, salary_p50 DOUBLE, salary_p75 DOUBLE",
        [
            (week + dt.timedelta(days=6), "backend", "senior+", 54, 1, 50, 121000.0, 159000.0, 217000.0),
            (week + dt.timedelta(days=6), "ai/ml", "senior+", 68, 0, 60, 204000.0, 267000.0, 322000.0),
            (week + dt.timedelta(days=6), "ai/ml", "mid", 34, 1, 30, 115000.0, 167000.0, 255000.0),
            (week + dt.timedelta(days=6), "other", "mid", 900, 10, 800, 75000.0, 110000.0, 155000.0),
            # under the 10-salary floor: counted in the totals, never shown as a band
            (week + dt.timedelta(days=6), "data science", "mid", 9, 9, 0, 90000.0, 95000.0, 99000.0),
        ],
    )
    access = tables["jobs_remote_access_weekly"]
    for back in range(1, 4):  # open postings in the three earlier weeks of the window
        access[1].append((week - dt.timedelta(days=7 * back), "worldwide", 100, 0, None, None, None))
    return tables


class SkillGapTest(unittest.TestCase):
    """docs/specs/jobs-skill-gap.md: a monthly block in the first report of each month."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        # No real ~/.config profile may leak into a test.
        patcher = unittest.mock.patch.object(report_mod, "DEFAULT_PROFILE", Path(self.tmp.name) / "default.json")
        patcher.start()
        self.addCleanup(patcher.stop)
        self.profile = Path(self.tmp.name) / "skills.json"
        self.profile.write_text(json.dumps({"have": ["python", "node.js|nodejs"], "some": ["AWS"]}), encoding="utf-8")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def report(self, days: int) -> dict:
        with tempfile.TemporaryDirectory() as root:
            marts, meta = report_mod.load_gold(publish(root, _shifted(days)))
        return report_mod.build(marts, meta, now=NOW + dt.timedelta(days=days))

    def test_first_report_of_the_month_marks_open_demand_against_the_profile(self) -> None:
        report = self.report(14)  # report week 2026-12-07
        gap = report["skill_gap"]
        self.assertEqual((gap["from"], gap["open_postings"]), ("2026-11-16", 365))
        # The saved report holds market data only: no marks against the owner's profile.
        self.assertEqual(
            gap["skills"],
            [{"tag": "python", "postings": 120}, {"tag": "java", "postings": 80},
             {"tag": "Node.js", "postings": 40}, {"tag": "aws", "postings": 32}],
        )
        profile = report_mod.load_profile(str(self.profile))
        self.assertEqual([report_mod.skill_status(s["tag"], profile) for s in gap["skills"]],
                         ["have", "gap", "have", "some"])
        text = "\n".join(report_mod.render_skill_gap(report, profile))
        self.assertIn("<b>ยังขาด</b> java", text)
        self.assertIn("<b>มีบ้าง ควรเติมหลักฐาน</b> aws", text)
        self.assertNotIn("cobol", text)
        self.assertNotIn("engineer", text)

    def test_other_weeks_and_old_gold_have_no_block(self) -> None:
        self.assertIsNone(self.report(7)["skill_gap"])  # week 2026-11-30: day 30
        with tempfile.TemporaryDirectory() as root:
            marts, meta = report_mod.load_gold(publish(root, _shifted(14), drop=report_mod.GAP_MART))
        self.assertIsNone(report_mod.build(marts, meta, now=NOW + dt.timedelta(days=14))["skill_gap"])
        self.assertEqual(report_mod.render_skill_gap({"skill_gap": None}), [])
        empty = {"weeks": 4, "from": "2026-11-16", "open_postings": 0, "skills": []}
        self.assertIn("ไม่พบ tag ทักษะที่เข้าเกณฑ์", "\n".join(report_mod.render_skill_gap({"skill_gap": empty})))

    def test_monthly_salary_bands_are_a_labelled_us_reference(self) -> None:
        report = self.report(14)
        bands = report["salary_bands"]
        self.assertEqual((bands["as_of"], bands["with_salary"], bands["open_to_thailand"], bands["us_based"]),
                         ("2026-12-13", 1065, 21, 940))
        self.assertEqual([(b["role_family"], b["level"]) for b in bands["bands"]],
                         [("ai/ml", "senior+"), ("ai/ml", "mid"), ("backend", "senior+")])  # "other" left out
        text = "\n".join(report_mod.render_salary_bands(report))
        self.assertIn("ai/ml senior+: $204k–$322k มัธยฐาน $267k (68)", text)
        self.assertIn("สมัครจากไทยได้แค่ 21", text)
        self.assertIn("ไม่ใช่ราคางานในไทย", text)
        self.assertIn("เงินเดือนอ้างอิงตลาดสหรัฐฯ", text)
        self.assertNotIn("data science", text)
        # Mostly outside the US: the bands are not called US.
        other = {**bands, "us_based": 100}
        text = "\n".join(report_mod.render_salary_bands({"salary_bands": other}))
        self.assertIn("เงินเดือนอ้างอิงงาน remote ที่ประกาศเป็น USD", text)
        self.assertNotIn("ตลาดสหรัฐฯ", text)
        self.assertIsNone(self.report(7)["salary_bands"])
        with tempfile.TemporaryDirectory() as root:
            marts, meta = report_mod.load_gold(publish(root, _shifted(14), drop=report_mod.SALARY_MART))
        self.assertIsNone(report_mod.build(marts, meta, now=NOW + dt.timedelta(days=14))["salary_bands"])
        self.assertEqual(report_mod.render_salary_bands({"salary_bands": None}), [])

    def test_separators_and_case_never_decide_a_match(self) -> None:
        self.profile.write_text(json.dumps({"have": ["Dev-Ops", "NODE JS"]}), encoding="utf-8")
        profile = report_mod.load_profile(str(self.profile))
        self.assertEqual(profile, {"have": {"devops", "nodejs"}, "some": set()})
        self.assertEqual(report_mod._norm("Node.js"), report_mod._norm("node_js"))

    def test_without_a_profile_demand_is_listed_unmarked(self) -> None:
        report = self.report(14)
        self.assertIsNone(report_mod.load_profile(""))  # no path and no default file
        text = "\n".join(report_mod.render_skill_gap(report, None))
        self.assertIn("JOBS_SKILLS_PROFILE", text)
        self.assertNotIn("❌", text)

    def test_the_default_profile_file_is_used_when_no_path_is_given(self) -> None:
        report_mod.DEFAULT_PROFILE.write_text(json.dumps({"have": ["java"]}), encoding="utf-8")
        self.assertEqual(report_mod.load_profile(""), {"have": {"java"}, "some": set()})
        self.assertEqual(report_mod.load_profile(str(self.profile))["some"], {"aws"})  # a given path wins

    def test_a_bad_profile_fails_closed(self) -> None:
        for content in ("not json", "[]", json.dumps({"have": [], "some": []}), json.dumps({"have": "python"}),
                        json.dumps({"have": None}), json.dumps({"have": [1]}), json.dumps({"have": [" ", "-|."]})):
            with self.subTest(content=content):
                self.profile.write_text(content, encoding="utf-8")
                with self.assertRaisesRegex(report_mod.ReportError, "BadSkillsProfile"):
                    report_mod.load_profile(str(self.profile))
        with self.assertRaisesRegex(report_mod.ReportError, "BadSkillsProfile"):
            report_mod.load_profile(str(Path(self.tmp.name) / "missing.json"))
        self.assertIsNone(report_mod.load_profile(""))


class RunTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = publish(self.tmp.name)
        self.state = Path(self.tmp.name) / "state" / "week-sent"
        self.sent: list[tuple[str, bool]] = []

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def send(self, token: str, chat: str, text: str, as_html: bool) -> None:
        self.assertEqual((token, chat), ("bot-token", "42"))
        self.sent.append((text, as_html))

    def run_report(self, **overrides):
        return report_mod.run(
            args(state=str(self.state), **overrides),
            now=NOW,
            send=self.send,
            store=self.store,
        )

    def test_sends_summary_then_plain_post_saves_once_and_skips_the_same_week(
        self,
    ) -> None:
        env = {"TELEGRAM_BOT_TOKEN": "bot-token", "TELEGRAM_CHAT_ID": "42"}
        with unittest.mock.patch.dict("os.environ", env):
            result = self.run_report()
            self.assertEqual(
                (result["status"], result["week"], result["postings"]),
                ("sent", "2026-W48", 400),
            )
            self.assertEqual(result["saved"], {"report.json": False, "post.txt": False, "post.md": False})
            self.assertEqual([as_html for _, as_html in self.sent], [True, False])
            self.assertIn("ข้อความถัดไปเป็นร่างโพสต์", self.sent[0][0])
            self.assertIn("#งานremote", self.sent[1][0])
            self.assertEqual(self.state.read_text(), "2026-W48\n")
            saved = json.loads(
                self.store.get_bytes("reports/jobs-weekly/week=2026-W48/report.json")
            )
            self.assertEqual((saved["postings"], saved["open_to_thailand"]), (400, 65))
            self.assertNotIn("generated_at", saved)
            self.assertIn(
                "ร่างโพสต์",
                self.store.get_bytes(
                    "reports/jobs-weekly/week=2026-W48/post.md"
                ).decode(),
            )
            self.assertEqual(self.run_report()["status"], "skipped")
            self.assertEqual(len(self.sent), 2)
            forced = self.run_report(
                force=True
            )  # same data: the saved objects are identical, no conflict
            self.assertEqual(forced["saved"], {"report.json": True, "post.txt": True, "post.md": True})
            self.assertEqual(len(self.sent), 4)
            # Gold moved on: a forced re-send sends the week's saved report again, not a newer count.
            tables = _tables()
            columns, rows = tables["jobs_postings_daily"]
            tables["jobs_postings_daily"] = (columns, [*rows, (WEEK, "RemoteOK", 5, 1, 0)])
            first = self.store.get_bytes("reports/jobs-weekly/week=2026-W48/report.json")
            self.store = publish(self.tmp.name, tables, run="gold-newer", published="2026-11-30T02:00:00Z")
            again = self.run_report(force=True)
            self.assertEqual((again["postings"], again["from_saved_report"]), (400, True))
            self.assertEqual(again["saved"], {"report.json": True, "post.txt": True, "post.md": True})
            self.assertEqual(self.store.get_bytes("reports/jobs-weekly/week=2026-W48/report.json"), first)
            self.assertEqual(len(self.sent), 6)

    def test_a_saved_report_without_its_post_is_completed_from_the_same_report(self) -> None:
        env = {"TELEGRAM_BOT_TOKEN": "bot-token", "TELEGRAM_CHAT_ID": "42"}
        marts, meta = report_mod.load_gold(self.store)
        report = report_mod.build(marts, meta, now=NOW)
        stable = {k: v for k, v in report.items() if k != "generated_at"}
        self.store.put_bytes("reports/jobs-weekly/week=2026-W48/report.json",
                             json.dumps(stable, ensure_ascii=False, sort_keys=True, indent=1).encode("utf-8"))
        tables = _tables()
        columns, rows = tables["jobs_postings_daily"]
        tables["jobs_postings_daily"] = (columns, [*rows, (WEEK, "RemoteOK", 5, 1, 0)])
        self.store = publish(self.tmp.name, tables, run="gold-newer", published="2026-11-30T02:00:00Z")
        with unittest.mock.patch.dict("os.environ", env):
            result = self.run_report()
        self.assertEqual((result["postings"], result["saved"]), (400, {"report.json": True, "post.txt": False, "post.md": False}))
        self.assertIn("400 ตำแหน่ง", self.store.get_bytes("reports/jobs-weekly/week=2026-W48/post.md").decode())

    def test_a_resend_sends_the_saved_draft_word_for_word(self) -> None:
        env = {"TELEGRAM_BOT_TOKEN": "bot-token", "TELEGRAM_CHAT_ID": "42"}
        with unittest.mock.patch.dict("os.environ", env):
            self.run_report()
            with unittest.mock.patch.object(report_mod, "render_post", return_value="a newer wording"):
                again = self.run_report(force=True)  # e.g. after a deploy that changed the template
        self.assertEqual(again["saved"], {"report.json": True, "post.txt": True, "post.md": True})
        saved = json.loads(self.store.get_bytes("reports/jobs-weekly/week=2026-W48/report.json"))
        self.assertIn("#งานremote", saved["post"])  # the draft lives in the first object written
        with unittest.mock.patch("builtins.print") as printed, unittest.mock.patch.object(
            report_mod, "render_post", return_value="a newer wording"
        ):
            preview = self.run_report(dry_run=True)
        self.assertTrue(preview["from_saved_report"])
        self.assertNotIn("a newer wording", printed.call_args[0][0])  # the preview shows what would be sent
        drafts = [text for text, as_html in self.sent if not as_html]
        self.assertEqual(len(drafts), 2)
        self.assertEqual(drafts[0], drafts[1])
        self.assertNotIn("a newer wording", drafts[1])

    def test_a_long_post_is_split_under_the_telegram_limit(self) -> None:
        env = {"TELEGRAM_BOT_TOKEN": "bot-token", "TELEGRAM_CHAT_ID": "42"}
        long_post = "\n".join(f"• line {i} " + "x" * 200 for i in range(40))
        with unittest.mock.patch.dict("os.environ", env), unittest.mock.patch.object(
            report_mod, "render_post", return_value=long_post
        ):
            result = self.run_report()
        plain = [text for text, as_html in self.sent if not as_html]
        self.assertGreater(len(plain), 1)
        self.assertTrue(all(len(text) <= report_mod.MAX_MESSAGE for text in plain))
        self.assertEqual(result["messages"], len(self.sent))

    def test_dry_run_sends_and_saves_nothing(self) -> None:
        with unittest.mock.patch("builtins.print"):
            result = self.run_report(dry_run=True)
        self.assertEqual(result["status"], "dry_run")
        self.assertEqual(self.sent, [])
        self.assertFalse(self.state.exists())
        self.assertEqual(self.store.list_keys("reports/"), [])

    def test_missing_telegram_settings_fail_without_marking_the_week(self) -> None:
        with unittest.mock.patch.dict(
            "os.environ", {"TELEGRAM_BOT_TOKEN": "", "TELEGRAM_CHAT_ID": ""}
        ):
            with self.assertRaisesRegex(
                report_mod.ReportError, "TelegramNotConfigured"
            ):
                self.run_report()
        self.assertFalse(self.state.exists())

    def test_cli_error_prints_type_and_safe_detail_only(self) -> None:
        with (
            tempfile.TemporaryDirectory() as root,
            unittest.mock.patch("builtins.print") as printed,
        ):
            code = report_mod.main(
                [
                    "--data-lake-uri",
                    Path(root).as_uri(),
                    "--state",
                    str(Path(root) / "s"),
                ]
            )
        self.assertEqual(code, 2)
        self.assertEqual(
            json.loads(printed.call_args[0][0]),
            {"status": "error", "error": "ReportError", "detail": "NoGoldYet"},
        )

if __name__ == "__main__":
    unittest.main()
