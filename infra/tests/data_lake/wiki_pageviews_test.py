#!/usr/bin/env python3
"""Offline tests for the Wikipedia top-articles capture (spec: docs/specs/wiki-pageviews.md)."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake.storage import ObjectNotFound, ObjectStore  # noqa: E402
from data_lake.verify_bronze import BronzeVerificationError  # noqa: E402
from data_lake.wiki_pageviews import (
    API,
    TOP_N,
    WikimediaError,
    _marker_key,
    _snapshot_key,
    capture,
    collect,
    http_fetch,
    main,
)  # noqa: E402

DAY = date(2026, 11, 10)
OBSERVED_AT = datetime(2026, 11, 12, 3, 51, tzinfo=timezone.utc)


def ranking(n: int, *, project: str = "th.wikipedia", day: date = DAY):
    return {
        "items": [
            {
                "project": project,
                "access": "all-access",
                "year": f"{day:%Y}",
                "month": f"{day:%m}",
                "day": f"{day:%d}",
                "articles": [
                    {
                        "article": f"Page_{i}" if i != 2 else "Special:Search",
                        "views": 1000 - i,
                        "rank": i,
                    }
                    for i in range(1, n + 1)
                ],
            }
        ]
    }


class FakeApi:
    def __init__(self, n: int = 250, fail: bool = False):
        self.n, self.fail, self.calls = n, fail, []

    def __call__(self, url: str):
        self.calls.append(url)
        if self.fail:
            raise WikimediaError("HTTP 404")
        project, _, year, month, day = url.removeprefix(API + "/").split("/")
        return ranking(
            self.n, project=project, day=date(int(year), int(month), int(day))
        )


class CollectTests(unittest.TestCase):
    def test_top_n_per_project_with_flags(self):
        fake = FakeApi()
        rows = collect(fake, DAY, pause=0)
        self.assertEqual(len(rows), 2 * TOP_N)
        self.assertEqual(fake.calls[0], f"{API}/th.wikipedia/all-access/2026/11/10")
        first = rows[0]
        self.assertEqual(first["id"], "th.wikipedia:Page_1@2026-11-10")
        self.assertFalse(first["namespace_page"])
        self.assertTrue(rows[1]["namespace_page"])
        self.assertEqual(len({r["id"] for r in rows}), len(rows))

    def test_empty_or_bad_shape_is_an_error(self):
        with self.assertRaises(WikimediaError):
            collect(lambda url: ranking(0), DAY, pause=0)
        with self.assertRaises(WikimediaError):
            collect(lambda url: {"nope": 1}, DAY, pause=0)

    def test_rankings_for_other_projects_or_days_are_rejected(self):
        for project, day in (
            ("ja.wikipedia", DAY),
            ("th.wikipedia", date(2026, 11, 9)),
        ):
            with self.subTest(project=project, day=day):
                fake = FakeApi(n=1)
                wrong = ranking(1, project=project, day=day)
                with self.assertRaisesRegex(WikimediaError, "response date or project"):
                    collect(
                        lambda url: wrong if "/th.wikipedia/" in url else fake(url),
                        DAY,
                        pause=0,
                    )

    def test_project_without_usable_rows_is_an_error(self):
        bad = {"items": [{"articles": [{"views": 3}]}]}
        with self.assertRaises(WikimediaError):
            collect(lambda url: bad, DAY, pause=0)

    def test_malformed_item_among_good_ones_is_an_error(self):
        for bad in (
            "not-an-object",
            {"views": 3, "rank": 1},
            {"article": "", "views": 3, "rank": 1},
            {"article": 42, "views": 3, "rank": 1},
        ):
            body = ranking(5)
            articles: list[object] = body["items"][0]["articles"]
            articles.insert(2, bad)
            with self.subTest(bad=bad), self.assertRaisesRegex(
                WikimediaError, "malformed ranking entry"
            ):
                collect(lambda url, body=body: body, DAY, pause=0)

    def test_missing_or_bad_rank_or_views_is_an_error(self):
        for bad in (
            {"views": None},
            {"rank": None},
            {"views": "12"},
            {"rank": True},
            {"views": -1},
            {"rank": 0},
        ):
            body = ranking(5)
            first = body["items"][0]["articles"][0]
            for key, value in bad.items():
                if value is None:
                    del first[key]
                else:
                    first[key] = value
            with self.subTest(bad=bad), self.assertRaisesRegex(
                WikimediaError, "bad rank or views"
            ):
                collect(lambda url, body=body: body, DAY, pause=0)

    def test_fetch_refuses_other_hosts(self):
        fetch = http_fetch()
        for url in ("file:///etc/passwd", "https://evil.example/api"):
            with self.assertRaises(WikimediaError):
                fetch(url)


class CaptureTests(unittest.TestCase):
    def test_rerun_same_day_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = capture(FakeApi(), tmp, day=DAY, pause=0, observed_at=OBSERVED_AT)
            proof = {
                "observed_at": "2026-11-12T03:51:00Z",
                "snapshot_date": DAY.isoformat(),
                "datasets": {"wiki_top_articles": 2 * TOP_N},
            }
            self.assertTrue(first["new"])
            self.assertEqual(first["bronze_snapshot"], proof)
            self.assertTrue(
                any(
                    "dataset=wiki_top_articles" in str(p)
                    for p in Path(tmp).rglob("*.parquet")
                )
            )
            revised = FakeApi(n=180)  # a different answer for the same day
            second = capture(revised, tmp, day=DAY, pause=0, observed_at=OBSERVED_AT)
            self.assertEqual(second["status"], "exists")
            self.assertFalse(second["new"])
            self.assertEqual(revised.calls, [])
            self.assertEqual(second["bronze_snapshot"], proof)
            self.assertEqual(len(list(Path(tmp).rglob("*.parquet"))), 1)
            self.assertTrue(
                capture(FakeApi(), tmp, day=date(2026, 11, 11), pause=0)["new"]
            )

    def test_marker_write_failure_retry_reuses_the_same_snapshot(self):
        real_put = ObjectStore.put_bytes

        def put_failing_marker(self, key, data, **kw):
            if key.endswith(f"view_date={DAY.isoformat()}.json"):
                raise OSError("marker write failed")
            return real_put(self, key, data, **kw)

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(ObjectStore, "put_bytes", put_failing_marker):
                with self.assertRaises(OSError):
                    capture(FakeApi(), tmp, day=DAY, pause=0)
            revised = FakeApi(n=180)  # the API answers differently on the retry
            retry = capture(revised, tmp, day=DAY, pause=0)
            self.assertEqual(retry["status"], "captured")
            self.assertFalse(
                retry["new"]
            )  # the Bronze batch from the first try is reused
            self.assertEqual(retry["records"], 2 * TOP_N)
            self.assertEqual(revised.calls, [])
            self.assertEqual(len(list(Path(tmp).rglob("*.parquet"))), 1)
            self.assertEqual(
                capture(FakeApi(), tmp, day=DAY, pause=0)["status"], "exists"
            )

    def test_readback_failure_does_not_publish_marker_or_accept_an_existing_part(self):
        real_get = ObjectStore.get_bytes

        def missing_bronze(store, key):
            data = real_get(store, key)
            if key.endswith(".parquet"):
                raise ObjectNotFound("simulated missing committed part")
            return data

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with mock.patch.object(ObjectStore, "get_bytes", missing_bronze):
                with self.assertRaises(BronzeVerificationError):
                    capture(FakeApi(n=2), tmp, day=DAY, pause=0)
            self.assertTrue((root / _snapshot_key(DAY)).exists())
            self.assertFalse((root / _marker_key(DAY)).exists())
            retry = FakeApi(fail=True)
            self.assertEqual(capture(retry, tmp, day=DAY, pause=0)["records"], 4)
            with mock.patch.object(ObjectStore, "get_bytes", missing_bronze):
                with self.assertRaises(BronzeVerificationError):
                    capture(retry, tmp, day=DAY, pause=0)
            self.assertEqual(retry.calls, [])

    def test_legacy_marker_reconciles_committed_landing_without_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = capture(FakeApi(n=1), tmp, day=DAY, pause=0)
            (root / _snapshot_key(DAY)).unlink()
            files = {
                path: path.stat().st_mtime_ns
                for path in root.rglob("*")
                if path.is_file()
            }
            fetch = FakeApi(fail=True)
            replay = capture(fetch, tmp, day=DAY, pause=0)
            self.assertEqual(
                replay["bronze_snapshot"]["datasets"], {"wiki_top_articles": 2}
            )
            self.assertEqual(replay["manifest_key"], first["manifest_key"])
            self.assertFalse(replay["new"])
            self.assertEqual(
                {
                    path: path.stat().st_mtime_ns
                    for path in root.rglob("*")
                    if path.is_file()
                },
                files,
            )
            manifest = json.loads((root / first["manifest_key"]).read_text())
            (root / manifest["raw"]["key"]).write_bytes(b"damaged landing")
            with self.assertRaises(BronzeVerificationError):
                capture(fetch, tmp, day=DAY, pause=0)
            self.assertEqual(fetch.calls, [])

    def test_wrong_date_in_pre_ingest_snapshot_fails_before_bronze(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ObjectStore(tmp)
            previous = collect(FakeApi(n=1), date(2026, 11, 9), pause=0)
            store.put_bytes(_snapshot_key(DAY), json.dumps(previous).encode())
            fetch = FakeApi(fail=True)
            with self.assertRaises(WikimediaError):
                capture(fetch, tmp, day=DAY, pause=0)
            self.assertEqual(fetch.calls, [])
            self.assertFalse((root / _marker_key(DAY)).exists())
            self.assertEqual(list(root.rglob("*.parquet")), [])

    def test_errors_exit_2(self):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            self.assertEqual(
                main(
                    ["--data-lake-uri", tmp, "--date", "2026-11-10"],
                    fetch=FakeApi(fail=True),
                    pause=0,
                ),
                2,
            )
            self.assertEqual(main(["--data-lake-uri", ""], fetch=FakeApi(), pause=0), 2)
            self.assertEqual(
                main(
                    ["--data-lake-uri", tmp, "--require-cloud"],
                    fetch=FakeApi(),
                    pause=0,
                ),
                2,
            )
            self.assertEqual(
                main(
                    ["--data-lake-uri", tmp, "--date", "10/11/2026"],
                    fetch=FakeApi(),
                    pause=0,
                ),
                2,
            )
        self.assertIn("WikimediaError", out.getvalue())


if __name__ == "__main__":
    unittest.main()
