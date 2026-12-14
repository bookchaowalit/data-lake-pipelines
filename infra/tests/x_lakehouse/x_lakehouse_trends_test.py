#!/usr/bin/env python3
"""Tests for the x-insights /trends/ page (trends.py, bi_site.render_trends; spec docs/specs/x-insights.md B8)."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from x_lakehouse import bi_site, trends  # noqa: E402
from x_lakehouse.digest import any_term  # noqa: E402

DENY = ("acme corp",)
END = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def blocked(row):
    return any_term(row, DENY)


def th(at, rank, name, posts=1000, **kw):
    return {"snapshot_at": at, "rank": rank, "trend_name": name, "post_count": posts,
            "search_url": f"https://x.com/search?q={name}", **kw}


def intl(at, country, rank, name):
    return {"snapshot_at": at, "country": country, "woeid": 1, "rank": rank, "trend_name": name}


def topic(at, qid, total, ratio, spike, name=None, **kw):
    return {"snapshot_at": at, "query_id": qid, "topic": name or qid, "total_24h": total, "max_hour_24h": total // 4,
            "max_hour_start_ict": at - timedelta(hours=3), "median_hour_prior6d": 10.0, "ratio": ratio,
            "spike": spike, **kw}


T1 = END - timedelta(days=2)
T2 = END - timedelta(hours=2)


def rows():
    th_rows = [th(T1, 1, "#Old"), th(T1, 2, "ข่าวด่วน"), th(T1, 3, "deal with Acme Corp"),
               th(T2, 1, "ข่าวด่วน", 5000), th(T2, 2, "#NewOne"), th(T2, 3, "#old", 900),
               th(END, 1, "too late"),  # at the window's end: not used
               th(END - timedelta(days=9), 1, "too old")]
    intl_rows = [intl(T1, "Japan", 1, "old"), intl(T2, "Japan", 1, "Anime"), intl(T2, "Japan", 2, "#NewOne"),
                 intl(T2, "United States", 1, "NFL"), intl(T2, "United States", 2, "anime"),
                 intl(T2, "Worldwide", 1, "<script>x</script>", )]
    topic_rows = [topic(T1, "q1", 400, 5.2, True), topic(T2, "q1", 100, 1.1, False),
                  topic(T2, "q2", 900, 7.5, True, "ทองคำ"), topic(T2, "q3", 50, 0.9, False, "Acme Corp mentions"),
                  topic(END - timedelta(days=20), "q4", 1, 9.0, True)]
    return th_rows, intl_rows, topic_rows


class BuildTests(unittest.TestCase):
    def setUp(self):
        self.v = trends.build(*rows(), END, blocked)

    def test_thailand_now_is_newest_snapshot_in_window(self):
        self.assertEqual(self.v.th_at, T2)
        self.assertEqual([t["name"] for t in self.v.th_now], ["ข่าวด่วน", "#NewOne", "#old"])

    def test_new_and_days_listed(self):
        by = {t["name"]: t for t in self.v.th_now}
        self.assertTrue(by["#NewOne"]["new"])
        self.assertFalse(by["#old"]["new"])  # "#Old" two days earlier is the same trend
        self.assertEqual(by["#old"]["days"], 2)

    def test_lasting_needs_two_listings(self):
        names = [t["name"] for t in self.v.lasting]
        self.assertIn("ข่าวด่วน", names)
        self.assertNotIn("#NewOne", names)
        self.assertEqual(self.v.lasting[0]["snapshots"], 2)

    def test_shared_counts_thailand_as_a_place(self):
        shared = {trends.norm(t["name"]): t["places"] for t in self.v.shared}
        self.assertEqual(shared["newone"], ["Japan", "Thailand"])
        self.assertEqual(shared["anime"], ["Japan", "United States"])
        self.assertEqual(shared["old"], ["Japan", "Thailand"])

    def test_world_now_is_newest_per_country(self):
        self.assertEqual(self.v.intl_now["Japan"], ["Anime", "#NewOne"])
        self.assertEqual(list(self.v.intl_now), ["Japan", "United States", "Worldwide"])

    def test_topics_newest_reading_spikes_first(self):
        self.assertEqual([t["topic"] for t in self.v.topics], ["ทองคำ", "q1"])
        self.assertEqual([(t["topic"], t["at"]) for t in self.v.spikes], [("ทองคำ", T2), ("q1", T1)])

    def test_client_rows_withheld_everywhere(self):
        self.assertEqual(self.v.withheld, 2)  # one trend, one topic
        flat = repr(self.v).lower()
        self.assertNotIn("acme", flat)

    def test_same_rows_same_view(self):
        self.assertEqual(repr(trends.build(*rows(), END, blocked)), repr(self.v))

    def test_empty(self):
        v = trends.build([], [], [], END, blocked)
        self.assertEqual((v.th_now, v.topics, v.shared, v.withheld), ([], [], [], 0))


def snap(view):
    s = bi_site.Snapshot(as_of=None, newest=None, daily=[], signals=[], claims=[], digests=[])
    s.trends = view
    return s


class RenderTests(unittest.TestCase):
    def test_page_escapes_links_and_marks_thai(self):
        html = bi_site.render_trends(snap(trends.build(*rows(), END, blocked)))
        self.assertIn('<a href="/trends/" aria-current="page">Trends</a>', html)
        self.assertNotIn("<script>x", html)
        self.assertIn("&lt;script&gt;x&lt;/script&gt;", html)
        self.assertIn('lang="th"', html)
        self.assertIn("<strong>new</strong>", html)
        self.assertIn("<strong>spike</strong>", html)
        self.assertIn("2 trend(s) or topic(s) naming a client are left out", html)
        self.assertNotIn("acme", html.lower())
        self.assertIn('data-kpi="spiking">1<', html)

    def test_unsafe_search_url_is_not_a_link(self):
        v = trends.build([th(T2, 1, "x", search_url="javascript:alert(1)")], [], [], END, blocked)
        html = bi_site.render_trends(snap(v))
        self.assertNotIn("javascript:", html)

    def test_not_loaded(self):
        html = bi_site.render_trends(snap(None))
        self.assertIn("could not be read", html)

    def test_site_has_trends_page_and_screen_keeps_it(self):
        view = trends.build(*rows(), END, blocked)
        s = bi_site.screen(snap(view), DENY)
        self.assertIs(s.trends, view)
        with tempfile.TemporaryDirectory() as tmp:
            info = bi_site.build_site(s, Path(tmp) / "site")
            self.assertTrue((Path(tmp) / "site" / "trends" / "index.html").exists())
        self.assertEqual(info["trends"], 3)


if __name__ == "__main__":
    unittest.main()
