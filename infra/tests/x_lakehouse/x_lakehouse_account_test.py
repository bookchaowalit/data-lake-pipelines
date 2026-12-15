#!/usr/bin/env python3
"""Tests for the x-insights /account/ page (account.py, bi_site.render_account; spec docs/specs/x-insights.md B9).

Every row here is synthetic."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from x_lakehouse import account, bi_site  # noqa: E402
from x_lakehouse.digest import any_term  # noqa: E402

DENY = ("acme corp",)
END = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)  # 19:00 ICT, 14 Dec
TODAY = date(2026, 12, 14)


def blocked(row):
    return any_term(row, DENY)


def day(d, handle="alpha", followers=100, source="run", **kw):
    at = datetime(d.year, d.month, d.day, 1, 0, tzinfo=timezone.utc) if source == "run" else None
    return {"snapshot_date": d, "snapshot_at": at, "handle": handle, "user_id": "1", "followers": followers,
            "following": 10, "posts": 50, "views_24h": 1000, "likes_24h": 20, "replies_24h": 3, "reposts_24h": 2,
            "mentions_24h": 1, "posts_24h": 1, "source": source, **kw}


def mention(pid, at, author="someone", own="alpha", **kw):
    return {"post_id": pid, "own_handle": own, "kind": "mention", "collected_at": at, "posted_at": at - timedelta(hours=1),
            "author_handle": author, "author_id": "9", "text": f"hello @{own} {pid}", "likes": 4, "replies": 0,
            "quotes": 0, "views": 300, "url": f"https://x.com/{author}/status/{pid}", "filter_flags": None, **kw}


def series(handle, start_followers, n=40, step=2):
    return [day(TODAY - timedelta(days=n - 1 - i), handle, start_followers + i * step) for i in range(n)]


class BuildTest(unittest.TestCase):
    def test_follower_change_and_week_totals(self):
        v = account.build(series("alpha", 100), [], END, blocked)
        a = v.accounts[0]
        self.assertEqual(a["handle"], "alpha")
        self.assertEqual(a["followers"], 100 + 39 * 2)
        self.assertEqual(a["gain_7d"], 14)
        self.assertEqual(a["gain_30d"], 60)
        self.assertEqual(a["week"]["views_24h"], 7000)
        self.assertEqual(len(a["days"]), account.DAYS)
        self.assertEqual(a["days"][0]["day"], TODAY)
        self.assertEqual(a["days"][0]["change"], 2)

    def test_run_row_beats_backfill_and_future_dropped(self):
        rows = [day(TODAY, followers=500, source="backfill_csv"), day(TODAY, followers=510),
                day(TODAY - timedelta(days=1), followers=505), day(TODAY + timedelta(days=1), followers=999)]
        a = account.build(rows, [], END, blocked).accounts[0]
        self.assertEqual(a["followers"], 510)
        self.assertEqual(a["days"][0]["change"], 5)
        self.assertEqual(len(a["days"]), 2)

    def test_gap_day_change_and_missing_week(self):
        rows = [day(TODAY - timedelta(days=3), followers=90), day(TODAY, followers=100)]
        a = account.build(rows, [], END, blocked).accounts[0]
        self.assertEqual(a["days"][0]["change"], 10)
        self.assertIsNone(a["gain_7d"])
        self.assertEqual(a["stale"], 0)

    def test_sorted_by_followers(self):
        v = account.build(series("small", 10, n=3) + series("big", 1000, n=3), [], END, blocked)
        self.assertEqual([a["handle"] for a in v.accounts], ["big", "small"])

    def test_mentions_dedupe_window_flags_and_screen(self):
        rows = [mention("1", END - timedelta(days=1)), mention("1", END - timedelta(hours=2), likes=9),
                mention("2", END - timedelta(days=40)),
                mention("3", END - timedelta(days=2), filter_flags="spam"),
                mention("4", END - timedelta(days=3), text="Acme Corp deal"),
                mention("5", END + timedelta(hours=1)),
                mention("6", END - timedelta(days=5), own="beta")]
        v = account.build([], rows, END, blocked)
        self.assertEqual([m["text"].split()[-1] for m in v.mentions], ["1", "6"])
        self.assertEqual(v.mentions[0]["likes"], 9)
        self.assertEqual(v.mention_total, 2)
        self.assertEqual(v.flagged, 1)
        self.assertEqual(v.withheld, 1)

    def test_screened_account_row(self):
        v = account.build([day(TODAY, handle="acme corp")], [], END, blocked)
        self.assertEqual(v.accounts, [])
        self.assertEqual(v.withheld, 1)

    def test_deterministic(self):
        rows = series("alpha", 100) + series("beta", 50)
        ms = [mention(str(i), END - timedelta(hours=i + 1)) for i in range(40)]
        a = account.build(rows, ms, END, blocked)
        b = account.build(list(reversed(rows)), list(reversed(ms)), END, blocked)
        self.assertEqual(a, b)
        self.assertEqual(len(a.mentions), account.TOP_MENTIONS)
        self.assertEqual(a.mention_total, 40)


def snap(view):
    s = bi_site.Snapshot(TODAY, None, [], [], [], [])
    s.account = view
    return s


class RenderTest(unittest.TestCase):
    def test_page(self):
        v = account.build(series("alpha", 100), [mention("1", END - timedelta(days=1), text="สวัสดี <b>x</b>")],
                          END, blocked)
        html = bi_site.render_account(snap(v))
        self.assertIn("<h1>My accounts</h1>", html)
        self.assertIn('data-kpi="followers">178<', html)
        self.assertIn('data-kpi="gain">+14<', html)
        self.assertIn("&lt;b&gt;x&lt;/b&gt;", html)
        self.assertNotIn("<b>x</b>", html)
        self.assertIn('lang="th"', html)
        self.assertIn('href="https://x.com/alpha"', html)
        self.assertIn('aria-current="page"', html)

    def test_unsafe_url_not_linked(self):
        v = account.build([], [mention("1", END - timedelta(days=1), url="javascript:alert(1)")], END, blocked)
        html = bi_site.render_account(snap(v))
        self.assertNotIn("javascript:", html)

    def test_not_loaded(self):
        html = bi_site.render_account(snap(None))
        self.assertIn("could not be read", html)

    def test_empty(self):
        html = bi_site.render_account(snap(account.build([], [], END, blocked)))
        self.assertIn("No account readings yet.", html)
        self.assertIn("No mentions in the last 30 days.", html)

    def test_site_has_page_and_nav(self):
        v = account.build(series("alpha", 100, n=3), [], END, blocked)
        with tempfile.TemporaryDirectory() as tmp:
            out = bi_site.build_site(snap(v), Path(tmp) / "site")
            self.assertEqual(out["pages"], 7)
            self.assertEqual(out["accounts"], 1)
            self.assertTrue((Path(tmp) / "site" / "account" / "index.html").exists())
            home = (Path(tmp) / "site" / "index.html").read_text()
            self.assertIn('href="/account/"', home)

    def test_screen_keeps_account(self):
        s = snap(account.build([], [], END, blocked))
        self.assertIs(bi_site.screen(s, DENY).account, s.account)


if __name__ == "__main__":
    unittest.main()
