#!/usr/bin/env python3
"""Tests for the jobs BI static site generator (snapshot DuckDB → HTML)."""

from __future__ import annotations

import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

HOSTILE = '<script>alert(1)</script>"&\''
PAGES = [
    "index.html", "boards/index.html", "skills/index.html", "companies/index.html", "pay-growth/index.html",
    "thai-pay-growth/index.html", "404.html",
]


def _snapshot(
    path: Path, *, as_of: str = "2026-10-22", empty: bool = False, pay_growth: bool = True, thai: bool = True
) -> None:
    """A snapshot with the same tables and columns jobs_bi_snapshot.py writes."""
    import duckdb

    con = duckdb.connect(str(path))
    try:
        con.execute(
            "create table jobs_postings_daily (posted_date date, board varchar, postings bigint, "
            "companies bigint, with_salary bigint)"
        )
        con.execute(
            "create table jobs_board_health (board varchar, postings_total bigint, companies bigint, "
            "last_posted_date date, last_seen_at timestamp, postings_7d bigint, as_of_date date)"
        )
        con.execute(
            "create table jobs_skills_demand (posted_week date, tag varchar, postings bigint, demand_rank bigint)"
        )
        con.execute(
            "create table jobs_company_hiring (company_key varchar, company varchar, postings_total bigint, "
            "postings_30d bigint, boards varchar[], first_posted_date date, last_posted_date date)"
        )
        if pay_growth:
            con.execute(
                "create table jobs_pay_growth (as_of_date date, role_family varchar, postings_28d bigint, "
                "postings_prev_28d bigint, open_to_thailand_28d bigint, with_salary bigint, salary_p50 double)"
            )
        if thai:
            con.execute(
                "create table jobs_thai_pay_growth (as_of_year integer, as_of_quarter integer, industry varchar, "
                "employed_k_4q double, employed_k_prev_4q double, quarters_4q bigint, quarters_prev_4q bigint, "
                "wage_baht double, wage_year integer, wage_quarter integer)"
            )
        con.execute(
            "create table gold_meta as select 'gold-abc' as gold_run_id, 'silver-def' as silver_run_id, "
            f"date '{as_of}' as as_of_date, timestamp '{as_of} 06:00:00' as max_seen_at"
        )
        if empty:
            return
        con.execute(
            f"""
            insert into jobs_postings_daily values
                (date '{as_of}' - 100, 'Old', 9, 1, 0),
                (date '{as_of}' - 89, 'Himalayas', 2, 1, 1),
                (date '{as_of}', 'Himalayas', 3, 2, 0),
                (date '{as_of}', ?, 1, 1, 0),
                (date '{as_of}' + 30, 'Future', 7, 1, 0)
            """,
            [HOSTILE],
        )
        con.execute(
            f"""
            insert into jobs_board_health values
                ('Himalayas', 5, 2, date '{as_of}', timestamp '{as_of} 06:00:00', 3, date '{as_of}'),
                (?, 1, 1, date '{as_of}' - 30, timestamp '{as_of} 05:00:00', 0, date '{as_of}'),
                ('NoDates', 2, 1, null, timestamp '{as_of} 04:00:00', 0, date '{as_of}')
            """,
            [HOSTILE],
        )
        # 2026-10-22 is a Thursday: the last complete week starts Monday 2026-10-12.
        con.execute(
            """
            insert into jobs_skills_demand values
                (date '2026-10-19', 'in-progress-week', 50, 1),
                (date '2026-10-12', 'python', 10, 1),
                (date '2026-10-12', ?, 4, 2),
                (date '2026-10-05', 'python', 6, 1),
                (date '2026-09-14', 'too-old', 99, 1)
            """,
            [HOSTILE],
        )
        con.execute(
            """
            insert into jobs_company_hiring values
                ('acme', 'Acme', 5, 4, ['Himalayas', 'Jobicy'], date '2026-09-01', date '2026-10-22'),
                (?, ?, 1, 1, [?], null, date '2026-10-01')
            """,
            [HOSTILE.lower(), HOSTILE, HOSTILE],
        )
        if pay_growth:
            con.execute(
                f"""
                insert into jobs_pay_growth values
                    (date '{as_of}', 'backend', 120, 100, 6, 40, 150000),    -- +20%, 5% open
                    (date '{as_of}', 'data engineer', 45, 50, 9, 12, 130000), -- -10%, 20% open
                    (date '{as_of}', ?, 30, 20, 0, 10, 90000),                -- +50%
                    (date '{as_of}', 'security', 40, 19, 0, 30, 170000),      -- prev under the floor
                    (date '{as_of}', 'frontend', 50, 40, 0, 9, 110000),       -- salaries under the floor
                    (date '{as_of}', 'other', 400, 200, 0, 99, 80000)         -- never plotted
                """,
                [HOSTILE],
            )
        if thai:
            con.execute(
                """
                insert into jobs_thai_pay_growth values
                    (2569, 3, 'ข้อมูลข่าวสารและการสื่อสาร', 180, 200, 4, 4, 28000, 2569, 3), -- -10%
                    (2569, 3, 'การผลิต', 660, 600, 4, 4, 14000, 2569, 3),                    -- +10%
                    (2569, 3, ?, 120, 100, 4, 4, 9000, 2569, 3),                             -- +20%
                    (2569, 3, 'กิจกรรมขององค์การระหว่างประเทศ', 3, 2, 4, 4, 28000, 2569, 3), -- under the floor
                    (2569, 3, 'การศึกษา', 100, 100, 3, 4, 25000, 2569, 3),                   -- a quarter missing
                    (2569, 3, 'การก่อสร้าง', 80, 80, 4, 4, null, 2569, 3),                   -- no wage
                    (2569, 3, 'การทำเหมืองแร่ และเหมืองหิน', 70, null, 4, 0, 16000, 2569, 3)  -- no earlier window
                """,
                [HOSTILE],
            )
    finally:
        con.close()


class JobsBiSiteTests(unittest.TestCase):
    def setUp(self):
        try:
            import duckdb  # noqa: F401
        except ImportError:
            self.skipTest("duckdb not installed")

    def _build(self, **kwargs):
        from data_lake.jobs_bi_site import build_site

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        database = Path(temp.name) / "jobs.duckdb"
        _snapshot(database, **kwargs)
        out = Path(temp.name) / "site"
        result = build_site(database, out)
        return out, result

    def _read(self, out: Path, page: str) -> str:
        return (out / page).read_text(encoding="utf-8")

    def test_every_page_and_asset_is_written(self):
        out, result = self._build()
        for page in PAGES:
            self.assertTrue((out / page).is_file(), page)
            self.assertIn('<html lang="en">', self._read(out, page))
            self.assertIn('href="#main"', self._read(out, page))
        self.assertTrue((out / "assets" / "site.css").is_file())
        self.assertTrue((out / "assets" / "filter.js").is_file())
        self.assertEqual(result["gold_run_id"], "gold-abc")

    def test_scraped_text_is_escaped_everywhere(self):
        out, _ = self._build()
        for page in PAGES:
            text = self._read(out, page)
            self.assertNotIn("<script>alert", text, page)
        for page in ("index.html", "boards/index.html", "skills/index.html", "companies/index.html",
                     "pay-growth/index.html"):
            self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", self._read(out, page), page)

    def test_pages_load_nothing_from_other_hosts_and_ship_a_strict_csp(self):
        out, _ = self._build()
        for page in PAGES:
            for ref in re.findall(r'(?:src|href)="([^"]*)"', self._read(out, page)):
                self.assertTrue(ref.startswith(("/", "#")), f"{page}: {ref}")
        headers = (out / "_headers").read_text(encoding="utf-8")
        self.assertIn("default-src 'none'", headers)
        self.assertIn("script-src 'self'", headers)
        self.assertNotIn("unsafe-inline", headers.split("script-src")[1].split(";")[0])

    def test_output_is_byte_for_byte_reproducible(self):
        from data_lake.jobs_bi_site import build_site

        out, _ = self._build()
        again = out.parent / "again"
        build_site(out.parent / "jobs.duckdb", again)
        first = {p.relative_to(out): p.read_bytes() for p in out.rglob("*") if p.is_file()}
        second = {p.relative_to(again): p.read_bytes() for p in again.rglob("*") if p.is_file()}
        self.assertEqual(first, second)

    def test_daily_chart_covers_the_90_dates_ending_on_as_of(self):
        out, _ = self._build()
        index = self._read(out, "index.html")
        self.assertIn("2026-07-25", index)  # as_of - 89: first date in the window
        self.assertNotIn("Old", index)  # as_of - 100
        self.assertNotIn("Future", index)
        self.assertIn('data-kpi="postings_90d">6<', index)  # 2 + 3 + 1 in the window

    def test_skills_use_the_last_complete_week(self):
        out, _ = self._build()
        skills = self._read(out, "skills/index.html")
        self.assertIn("2026-10-12", skills)
        self.assertNotIn("in-progress-week", skills)
        self.assertNotIn("too-old", skills)
        self.assertIn("python", skills)

    def test_four_week_view_shows_exact_weekly_counts_not_sums_of_top_50s(self):
        # The Gold mart keeps each week's top 50 only, so a tag missing from a
        # week means "not in that week's top 50", never zero: no summing.
        out, _ = self._build()
        skills = self._read(out, "skills/index.html")
        self.assertNotIn("Weeks in the top 50", skills)
        for week in ("2026-09-21", "2026-09-28", "2026-10-05", "2026-10-12"):
            self.assertIn(f">{week}</th>", skills)
        python_row = re.search(r'<tr><th scope="row">python</th>.*?</tr>', skills.split("skills-4w")[1]).group(0)
        self.assertIn('<td class="num">—</td><td class="num">—</td><td class="num">6</td><td class="num">10</td>', python_row)

    def test_boards_flag_quiet_and_undated_boards(self):
        out, _ = self._build()
        boards = self._read(out, "boards/index.html")
        self.assertIn("Quiet 14+ days", boards)
        self.assertIn("No posted date", boards)

    def test_pay_growth_plots_named_families_past_both_floors(self):
        from data_lake.jobs_bi_site import load_snapshot, pay_growth_points

        out, _ = self._build()
        overall, points = pay_growth_points(load_snapshot(out.parent / "jobs.duckdb"))
        # all postings: 685 now vs 429 before
        self.assertEqual(round(overall, 1), 59.7)
        # growth against all postings: 1.5 / 1.597 - 1, 1.2 / 1.597 - 1, 0.9 / 1.597 - 1
        self.assertEqual(
            [(p["family"], round(p["growth"], 1), p["salary"], p["open"]) for p in points],
            [(HOSTILE, -6.1, 90000.0, False), ("backend", -24.8, 150000.0, False),
             ("data engineer", -43.6, 130000.0, True)],
        )
        page = self._read(out, "pay-growth/index.html")
        # Open to Thailand is a diamond, not only a colour: 1 open dot + its legend swatch, 2 closed + theirs.
        self.assertEqual(page.count('<path class="dot open"'), 1 + 1)
        self.assertEqual(page.count('<circle class="dot"'), 2 + 1)
        self.assertIn("over the last 56 days", page)
        self.assertIn("All postings (+60%)", page)
        security = re.search(r'<tr><th scope="row">security</th>.*?</tr>', page).group(0)
        self.assertIn('<td class="num">$170K</td><td class="num">30</td><td class="num">—</td><td class="num">—</td>', security)
        frontend = re.search(r'<tr><th scope="row">frontend</th>.*?</tr>', page).group(0)
        self.assertIn('<td class="num">—</td><td class="num">9</td><td class="num">-22%</td><td class="num">+25%</td>', frontend)

    def test_table_uses_unrounded_all_postings_growth(self):
        # 1 posting now against 3,000 before: all postings -99.97%, which rounds to -100% (no relative growth).
        from data_lake.jobs_bi_site import Snapshot, render_pay_growth

        meta = {"gold_run_id": "g", "silver_run_id": "s", "as_of_date": None, "max_seen_at": None}
        rows = [{"role_family": "backend", "postings_28d": 1, "postings_prev_28d": 3000, "open_to_thailand_28d": 0,
                 "with_salary": 0, "salary_p50": None}]
        page = render_pay_growth(Snapshot(meta, [], [], [], [], rows))
        backend = re.search(r'<tr><th scope="row">backend</th>.*?</tr>', page).group(0)
        self.assertIn('<td class="num">+0%</td><td class="num">-100%</td>', backend)

    def test_labels_stay_inside_the_plot(self):
        from data_lake.jobs_bi_site import _pay_growth_chart

        points = [
            {"family": "software engineer", "growth": -20.0, "salary": 150000.0, "open": False},
            {"family": "backend", "growth": -17.0, "salary": 150000.0, "open": False},
            {"family": "frontend", "growth": 40.0, "salary": 200000.0, "open": True},
        ]
        svg = _pay_growth_chart(0.0, points)
        labels = re.findall(
            r'<text class="dot-label" x="([-\d.]+)" y="[-\d.]+" text-anchor="(start|end)">([^<]+)</text>', svg
        )
        # The families at either edge get their label inside the plot. backend sits on the median line 30px from
        # software engineer, under the "Median of families" text and beside the lower-left corner label: every
        # spot within reach either covers one of those, the zero line, or needs a leader across software
        # engineer's label, so it is named under the chart instead.
        drawn = {text for _, _, text in labels}
        self.assertLessEqual({"software engineer", "frontend"}, drawn)
        for family in {"software engineer", "backend", "frontend"} - drawn:
            self.assertIn(family, re.search(r"No room for the label of ([^<]+) on the chart", svg).group(1))
        for x, anchor, text in labels:
            width = 8.0 * len(text)
            x0 = float(x) if anchor == "start" else float(x) - width
            self.assertGreaterEqual(x0, 64, text)  # left margin of the plot
            self.assertLessEqual(x0 + width, 900 - 24, text)

    def test_dot_labels_avoid_the_reference_labels(self):
        from data_lake.jobs_bi_site import _pay_growth_chart

        # backend sits just above the median line at its left end, where "Median of families" is written.
        points = [
            {"family": "backend", "growth": -29.0, "salary": 150500.0, "open": False},
            {"family": "frontend", "growth": 10.0, "salary": 150000.0, "open": False},
            {"family": "devops", "growth": 20.0, "salary": 100000.0, "open": False},
        ]
        svg = _pay_growth_chart(0.0, points)
        ref = re.search(r'<text class="ref-label" x="([-\d.]+)" y="([-\d.]+)">Median of families', svg)
        rx, ry = float(ref.group(1)), float(ref.group(2))
        for x, y, anchor, text in re.findall(
            r'<text class="dot-label" x="([-\d.]+)" y="([-\d.]+)" text-anchor="(start|end)">([^<]+)</text>', svg
        ):
            x0 = float(x) if anchor == "start" else float(x) - 8.0 * len(text)
            overlaps_x = x0 < rx + 7.0 * len("Median of families $150K") and x0 + 8.0 * len(text) > rx
            overlaps_y = float(y) - 14 < ry + 3 and float(y) + 16 > ry - 13
            self.assertFalse(overlaps_x and overlaps_y, text)

    def test_families_at_the_same_spot_keep_true_positions_and_stay_visible(self):
        from data_lake.jobs_bi_site import _pay_growth_chart

        points = [
            {"family": "backend", "growth": 10.0, "salary": 150000.0, "open": False},
            {"family": "frontend", "growth": 10.0, "salary": 150000.0, "open": True},
            {"family": "devops", "growth": -10.0, "salary": 120000.0, "open": False},
        ]
        svg = _pay_growth_chart(0.0, points)
        circle = re.search(r'<circle class="dot" cx="([-\d.]+)" cy="([-\d.]+)" r="7"><title>backend', svg)
        diamond = re.search(r'<path class="dot open" d="M([-\d.]+) ([-\d.]+)L', svg)
        # Same data, same spot: nothing is moved off its value.
        self.assertEqual((circle.group(1), float(circle.group(2))), (diamond.group(1), float(diamond.group(2)) + 9))
        # The larger diamond is drawn first, so the circle on top leaves its corners showing.
        self.assertLess(svg.index('<path class="dot open"'), svg.index('<title>backend'))
        drawn = re.findall(r'<text class="dot-label"[^>]*>([^<]+)</text>', svg)
        self.assertIn("backend", drawn)
        self.assertIn("frontend", drawn)

    def test_a_label_with_no_free_spot_is_left_off_and_named(self):
        from data_lake.jobs_bi_site import _pay_growth_chart

        # 120 families on one salary in a narrow growth band: not every label fits.
        points = [{"family": f"family {i:02d}", "growth": i / 10, "salary": 150000.0 + i, "open": False}
                  for i in range(120)]
        svg = _pay_growth_chart(0.0, points)
        drawn = re.findall(r'<text class="dot-label"[^>]*>([^<]+)</text>', svg)
        self.assertLess(len(drawn), 120)
        self.assertIn("No room for the label of", svg)
        boxes = []
        for x, y, anchor, text in re.findall(
            r'<text class="dot-label" x="([-\d.]+)" y="([-\d.]+)" text-anchor="(start|end)">([^<]+)</text>', svg
        ):
            w = 8.0 * len(text)
            x0 = float(x) if anchor == "start" else float(x) - w
            boxes.append((x0, float(y) - 12, x0 + w, float(y) + 14))
        for i, a in enumerate(boxes):
            for b in boxes[i + 1:]:
                self.assertTrue(a[2] <= b[0] or a[0] >= b[2] or a[3] <= b[1] or a[1] >= b[3], (a, b))

    def test_thai_pay_growth_plots_industries_past_the_floors(self):
        from data_lake.jobs_bi_site import load_snapshot, thai_pay_growth_points

        out, _ = self._build()
        overall, points = thai_pay_growth_points(load_snapshot(out.parent / "jobs.duckdb"))
        # Complete industries only: 1,043 thousand now vs 982 before (education's missing quarter is left out).
        self.assertEqual(round(overall, 2), 6.21)
        self.assertEqual(
            [(p["family"], round(p["growth"], 1), p["salary"]) for p in points],
            [(HOSTILE, 13.0, 9000.0), ("การผลิต", 3.6, 14000.0), ("ไอที/สื่อสาร", -15.3, 28000.0)],
        )
        page = self._read(out, "thai-pay-growth/index.html")
        # Thai runs carry lang="th" (design floor, WCAG 3.1.2); the checks below read the text without the spans.
        self.assertIn('<span lang="th">ไตรมาส</span>', page)
        self.assertNotRegex(page, r"<title[^>]*>[^<]*<span")  # SVG tooltips stay plain text
        page = re.sub(r'<span lang="th">(.*?)</span>', r"\1", page)
        self.assertIn("Q3 2026 (ไตรมาส 3/2569)", page)
        self.assertIn("All industries (+6.2%)", page)
        self.assertIn("฿28K · -15.3%", page)  # short label on the chart, compact baht
        education = re.search(r'<tr><th scope="row">การศึกษา</th>.*?</tr>', page).group(0)
        self.assertIn('<td class="num">฿25,000</td><td class="num">—</td><td class="num">—</td>', education)
        construction = re.search(r'<tr><th scope="row">การก่อสร้าง</th>.*?</tr>', page).group(0)
        self.assertIn('<td class="num">—</td><td class="num">-5.8%</td><td class="num">0.0%</td>', construction)
        self.assertNotIn("-0.0%", page)
        # A window the survey has no figure for reads "—", not 0 thousand.
        mining = re.search(r'<tr><th scope="row">การทำเหมืองแร่ และเหมืองหิน</th>.*?</tr>', page).group(0)
        self.assertIn('<td class="num">70</td><td class="num">—</td>', mining)

    def test_thai_page_without_or_with_an_empty_mart_still_builds(self):
        out, result = self._build(thai=False)
        self.assertIn("no Thai pay × growth mart yet", self._read(out, "thai-pay-growth/index.html"))
        self.assertEqual(result["pages"], len(PAGES))
        out, _ = self._build(empty=True)
        self.assertIn("have not been read yet", self._read(out, "thai-pay-growth/index.html"))

    def test_leaders_cross_no_label_and_labels_cover_no_leader(self):
        from data_lake.jobs_bi_site import THAI_TEXT, _glyphs, _pay_growth_chart

        # 20 dots in a tight cluster, so many labels need a leader.
        points = [{"family": f"อุตสาหกรรม {i:02d}", "growth": (i % 5) * 0.6, "salary": 15000.0 + 400 * i,
                   "open": False} for i in range(20)]
        svg = _pay_growth_chart(0.0, points, THAI_TEXT)
        boxes = []
        for x, y, anchor, text in re.findall(
            r'<text class="dot-label" x="([-\d.]+)" y="([-\d.]+)" text-anchor="(start|end)">([^<]+)</text>', svg
        ):
            w = 8.0 * _glyphs(text)
            x0 = float(x) if anchor == "start" else float(x) - w
            boxes.append((x0 + 1, float(y) - 10, x0 + w - 1, float(y) + 12))
        leaders = re.findall(r'<line class="leader" x1="([-\d.]+)" y1="([-\d.]+)" x2="([-\d.]+)" y2="([-\d.]+)"/>', svg)
        self.assertTrue(leaders)
        for x1, y1, x2, y2 in (tuple(map(float, line)) for line in leaders):
            length = ((x2 - x1) ** 2 + (y2 - y1) ** 2) ** 0.5
            for i in range(4, int(length // 4)):  # past its own dot, short of its own label
                px, py = x1 + (x2 - x1) * i * 4 / length, y1 + (y2 - y1) * i * 4 / length
                if ((px - x2) ** 2 + (py - y2) ** 2) ** 0.5 < 6:
                    continue
                for b in boxes:
                    self.assertFalse(b[0] < px < b[2] and b[1] < py < b[3], ((x1, y1, x2, y2), b))

    def test_gold_without_the_pay_growth_mart_still_builds(self):
        out, result = self._build(pay_growth=False)
        self.assertIn("no pay × growth mart yet", self._read(out, "pay-growth/index.html"))
        self.assertEqual(result["pages"], len(PAGES))

    def test_empty_marts_still_build(self):
        out, result = self._build(empty=True)
        self.assertIn("No postings", self._read(out, "index.html"))
        self.assertEqual(result["pages"], len(PAGES))


if __name__ == "__main__":
    unittest.main()
