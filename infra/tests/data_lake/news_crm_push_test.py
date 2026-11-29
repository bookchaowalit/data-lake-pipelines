#!/usr/bin/env python3
"""Tests for the news Gold → Agency CRM push (sales-crm SPEC-006, docs/specs/news-marts.md item 9)."""

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import news_crm_push  # noqa: E402


def _snapshot(path: Path, rows: int = 3) -> None:
    import duckdb

    con = duckdb.connect(str(path))
    try:
        con.execute(
            "create table news_latest_articles (publisher varchar, section varchar, published_at timestamp, "
            "headline varchar, canonical_url varchar, rank bigint)"
        )
        for n in range(1, rows + 1):
            con.execute(
                "insert into news_latest_articles values (?, ?, timestamp '2026-11-29 01:02:03', ?, ?, ?)",
                ["Blognone", "unspecified" if n == 1 else "technology", f"ข่าว {n}", f"https://www.blognone.com/node/{n}", n],
            )
    finally:
        con.close()


class NewsCrmPushTest(unittest.TestCase):
    def test_rows_become_ingest_items_without_unspecified_section(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "news.duckdb"
            _snapshot(path)
            articles = news_crm_push.articles_from_snapshot(path)
        self.assertEqual(len(articles), 3)
        self.assertEqual(articles[0], {"publisher": "Blognone", "headline": "ข่าว 1",
                                       "canonical_url": "https://www.blognone.com/node/1",
                                       "published_at": "2026-11-29T01:02:03Z"})
        self.assertEqual(articles[1]["section"], "technology")

    def test_push_sends_batches_and_sums_counts(self) -> None:
        sent = []

        def post(url, token, body):
            sent.append((url, token, len(body["articles"])))
            return {"received": len(body["articles"]), "stored": 1, "matched_companies": 1}

        good = {"publisher": "Blognone", "headline": "ข่าว", "canonical_url": "https://www.blognone.com/node/1",
                "published_at": "2026-11-29T01:02:03Z"}
        bad = [dict(good, canonical_url="http://www.blognone.com/node/2"), dict(good, headline="ข" * 301),
               dict(good, headline=" "), dict(good, canonical_url="https://x.test/" + "a" * 1000),
               dict(good, publisher=""), dict(good, section="s" * 101)]
        articles = [dict(good, canonical_url=f"https://www.blognone.com/node/{n}") for n in range(95)] + bad
        totals = news_crm_push.push(articles, "https://crm.example.test/api/v1/crm/agency/radar/news", "t", post=post)
        self.assertEqual([size for _, _, size in sent], [40, 40, 15])  # the six outside the contract are not sent
        self.assertEqual(totals, {"batches": 3, "received": 95, "stored": 3, "skipped": 6})
        with self.assertRaises(ValueError):
            news_crm_push.push(articles, "http://crm.example.test/x", "t", post=post)

    def test_batches_fit_the_crm_body_limit(self) -> None:
        item = {"publisher": "Bangkok Post Business", "section": "business", "headline": "ข่าว" * 100,
                "canonical_url": "https://www.bangkokpost.com/business/" + "x" * 200, "published_at": "2026-11-29T01:02:03Z"}
        body = json.dumps({"articles": [item] * news_crm_push.BATCH}, ensure_ascii=False).encode("utf-8")
        self.assertLess(len(body), 64 * 1024)

    def test_main_skips_without_settings_and_prints_counts_only(self) -> None:
        out = io.StringIO()
        with mock.patch.dict("os.environ", {"CRM_NEWS_INGEST_URL": "", "CRM_NEWS_INGEST_TOKEN": ""}), \
                mock.patch.object(sys, "argv", ["x", "--manifest-key", "k"]), redirect_stdout(out):
            self.assertEqual(news_crm_push.main(), 0)
        self.assertEqual(json.loads(out.getvalue())["status"], "skipped")

        def fake_snapshot(key, target, data_lake_uri=""):
            _snapshot(target, rows=2)

        out = io.StringIO()
        env = {"CRM_NEWS_INGEST_URL": "https://crm.example.test/api/v1/crm/agency/radar/news", "CRM_NEWS_INGEST_TOKEN": "t"}
        with mock.patch.dict("os.environ", env), mock.patch.object(sys, "argv", ["x", "--manifest-key", "k"]), \
                mock.patch.object(news_crm_push, "build_bi_snapshot", fake_snapshot), \
                mock.patch.object(news_crm_push, "http_post", return_value={"received": 2, "stored": 1}), \
                redirect_stdout(out):
            self.assertEqual(news_crm_push.main(), 0)
        printed = out.getvalue()
        self.assertEqual(json.loads(printed), {"status": "success", "articles": 2, "batches": 1, "received": 2, "stored": 1,
                                               "skipped": 0})
        self.assertNotIn("ข่าว", printed)

        out = io.StringIO()
        with mock.patch.dict("os.environ", env), mock.patch.object(sys, "argv", ["x", "--manifest-key", "k"]), \
                mock.patch.object(news_crm_push, "build_bi_snapshot", side_effect=RuntimeError("secret detail")), \
                redirect_stdout(out):
            self.assertEqual(news_crm_push.main(), 2)
        self.assertEqual(json.loads(out.getvalue()), {"status": "failed", "error": "RuntimeError"})


if __name__ == "__main__":
    unittest.main()
