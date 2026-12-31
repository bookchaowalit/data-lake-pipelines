#!/usr/bin/env python3
"""Offline tests for content channel stats (spec: docs/specs/content-channels-line-oa.md)."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import sys
import tempfile
import os
import unittest
from unittest import mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

import data_lake.content_channels as cc  # noqa: E402
from data_lake.content_channels import (  # noqa: E402
    GOOGLE_TOKEN_URL,
    ChannelError,
    Incomplete,
    capture,
    collect_line,
    collect_youtube,
    http_client,
    main,
)

TODAY = dt.date(2026, 11, 29)
ENV = {
    "YOUTUBE_CLIENT_ID": "cid", "YOUTUBE_CLIENT_SECRET": "csecret", "YOUTUBE_REFRESH_TOKEN": "rtok",
    "LINE_CHANNEL_ACCESS_TOKEN": "ltok",
}


def channel(hidden=False):
    return {"items": [{
        "id": "UC1",
        "statistics": {"subscriberCount": "120", "viewCount": "5000", "videoCount": "3", "hiddenSubscriberCount": hidden},
        "contentDetails": {"relatedPlaylists": {"uploads": "UU1"}},
    }]}


PLAYLIST_P1 = {"items": [
    {"contentDetails": {"videoId": "v3", "videoPublishedAt": "2026-11-20T00:00:00Z"}},
    {"contentDetails": {"videoId": "v2", "videoPublishedAt": "2026-10-01T00:00:00Z"}},
], "nextPageToken": "P2"}
PLAYLIST_P2 = {"items": [
    {"contentDetails": {"videoId": "v1", "videoPublishedAt": "2026-01-01T00:00:00Z"}},  # older than 90 days
    {"contentDetails": {"videoId": "v0", "videoPublishedAt": "2025-01-01T00:00:00Z"}},
], "nextPageToken": "P3"}
VIDEOS = {"items": [
    {"id": "v3", "statistics": {"viewCount": "10", "likeCount": "2"}, "status": {"privacyStatus": "public"}},
    {"id": "v2", "statistics": {"viewCount": "30", "likeCount": "4", "commentCount": "1"}, "status": {"privacyStatus": "public"}},
    {"id": "v9", "statistics": {"viewCount": "5"}, "status": {"privacyStatus": "private"}},
]}


class FakeHttp:
    def __init__(self, line_status=None, fail_youtube=False, videos=None, playlist=None):
        self.calls: list[tuple[str, dict, dict | None]] = []
        self.line_status = line_status or {}
        self.fail_youtube = fail_youtube
        self.videos = VIDEOS["items"] if videos is None else videos
        self.playlist = playlist

    def __call__(self, url, headers, form=None):
        self.calls.append((url, headers, form))
        if url == GOOGLE_TOKEN_URL:
            if self.fail_youtube:
                raise ChannelError("HTTP 400")
            return {"access_token": "atok"}
        if "/channels?" in url:
            return channel()
        if "/playlistItems?" in url:
            if self.playlist is not None:
                return self.playlist
            return PLAYLIST_P2 if "pageToken=P2" in url else PLAYLIST_P1
        if "/videos?" in url:
            asked = set(url.split("id=", 1)[1].split(","))
            return {"items": [v for v in self.videos if v["id"] in asked]}
        if "/insight/followers?" in url:
            date = url.rsplit("=", 1)[1]
            status = self.line_status.get(("followers", date), "ready")
            return {"status": status, "followers": 50, "targetedReaches": 40, "blocks": 2}
        if "/insight/message/delivery?" in url:
            date = url.rsplit("=", 1)[1]
            status = self.line_status.get(("delivery", date), "ready")
            return {"status": status, "broadcast": 10, "chat": 3, "apiBroadcast": 7}
        raise AssertionError(f"unexpected call {url}")


class YouTubeTest(unittest.TestCase):
    def test_non_public_videos_are_not_stored(self):
        out = collect_youtube(FakeHttp(), "atok", TODAY)
        self.assertNotIn("v9", [p["post_id"] for p in out["post_daily"]])

    def test_page_cap_before_cutoff_is_incomplete(self):
        class Endless(FakeHttp):
            def __call__(self, url, headers, form=None):
                if "/playlistItems?" in url:
                    return {"items": [{"contentDetails": {"videoId": "vx", "videoPublishedAt": "2026-11-28T00:00:00Z"}}],
                            "nextPageToken": "more"}
                return super().__call__(url, headers, form)
        with self.assertRaises(Incomplete):
            collect_youtube(Endless(), "atok", TODAY)

    def test_channel_and_recent_posts_only(self):
        http = FakeHttp()
        out = collect_youtube(http, "atok", TODAY)
        [row] = out["channel_daily"]
        self.assertEqual(row["id"], "youtube:UC1:2026-11-29")
        self.assertEqual((row["followers"], row["views"], row["posts"]), (120, 5000, 3))
        self.assertEqual([p["post_id"] for p in out["post_daily"]], ["v2", "v3"])
        # the walk stops at the first upload older than 90 days: page P3 is never asked
        self.assertFalse(any("pageToken=P3" in c[0] for c in http.calls))

    def test_missing_metrics_are_none_not_zero(self):
        out = collect_youtube(FakeHttp(), "atok", TODAY)
        v3 = next(p for p in out["post_daily"] if p["post_id"] == "v3")
        self.assertIsNone(v3["comments"])
        self.assertIsNone(v3["shares"])

    def test_hidden_subscribers_are_none(self):
        class Hidden(FakeHttp):
            def __call__(self, url, headers, form=None):
                if "/channels?" in url:
                    return channel(hidden=True)
                return super().__call__(url, headers, form)
        self.assertIsNone(collect_youtube(Hidden(), "atok", TODAY)["channel_daily"][0]["followers"])

    def test_more_than_one_channel_is_an_error(self):
        class Two(FakeHttp):
            def __call__(self, url, headers, form=None):
                if "/channels?" in url:
                    return {"items": channel()["items"] * 2}
                return super().__call__(url, headers, form)
        with self.assertRaises(ChannelError):
            collect_youtube(Two(), "atok", TODAY)


class LineTest(unittest.TestCase):
    def test_only_dates_where_both_endpoints_are_ready(self):
        status = {("followers", "20261128"): "unready", ("delivery", "20261127"): "unready"}
        out = collect_line(FakeHttp(line_status=status), "ltok", TODAY)
        dates = [r["report_date"] for r in out["line_oa_daily"]]
        self.assertNotIn("2026-11-28", dates)
        self.assertNotIn("2026-11-27", dates)
        self.assertEqual(len(dates), 5)
        self.assertEqual([r["report_date"] for r in out["_unready"]], ["2026-11-27", "2026-11-28"])

    def test_only_insight_endpoints_are_called(self):
        http = FakeHttp()
        collect_line(http, "ltok", TODAY)
        self.assertTrue(all("/v2/bot/insight/" in c[0] for c in http.calls))
        self.assertEqual(http.calls[0][1], {"Authorization": "Bearer ltok"})

    def test_missing_delivery_metric_is_none(self):
        row = collect_line(FakeHttp(), "ltok", TODAY)["line_oa_daily"][0]
        self.assertEqual(row["delivered_chat"], 3)
        self.assertEqual(row["delivered_api_broadcast"], 7)
        self.assertIsNone(row["delivered_targeting"])
        self.assertIsNone(row["delivered_api_multicast"])

    def test_overlapping_window_next_day_writes_only_the_new_date(self):
        with tempfile.TemporaryDirectory() as lake:
            capture(FakeHttp(), ["line_oa"], ENV, lake, TODAY)
            nxt = capture(FakeHttp(), ["line_oa"], ENV, lake, TODAY + dt.timedelta(days=1))
            keys = nxt["channels"]["line_oa"]["line_oa_daily"]["manifest_keys"]
        self.assertEqual(len(keys), 7)
        self.assertTrue(nxt["channels"]["line_oa"]["line_oa_daily"]["new"])

    def test_date_never_ready_fails_the_run_once(self):
        oldest = (TODAY - dt.timedelta(days=7)).strftime("%Y%m%d")
        with tempfile.TemporaryDirectory() as lake:
            report = capture(FakeHttp(line_status={("delivery", oldest): "unready"}), ["line_oa"], ENV, lake, TODAY)
        self.assertEqual(report["status"], "partial")
        self.assertEqual(report["channels"]["line_oa"]["error"], "ReportDateNeverReady")


class CaptureTest(unittest.TestCase):
    def test_rerun_same_day_writes_nothing_new(self):
        with tempfile.TemporaryDirectory() as lake:
            first = capture(FakeHttp(), ["youtube", "line_oa"], ENV, lake, TODAY)
            second = capture(FakeHttp(), ["youtube", "line_oa"], ENV, lake, TODAY)
        self.assertEqual(first["status"], "captured")
        self.assertTrue(first["channels"]["youtube"]["post_daily"]["new"])
        self.assertFalse(second["channels"]["youtube"]["post_daily"]["new"])
        self.assertFalse(second["channels"]["line_oa"]["line_oa_daily"]["new"])

    def test_one_channel_failing_keeps_the_other(self):
        with tempfile.TemporaryDirectory() as lake:
            report = capture(FakeHttp(fail_youtube=True), ["youtube", "line_oa"], ENV, lake, TODAY)
        self.assertEqual(report["status"], "partial")
        self.assertEqual(report["channels"]["youtube"], {"error": "ChannelError"})
        self.assertEqual(report["channels"]["line_oa"]["line_oa_daily"]["records"], 7)

    def test_missing_secret_names_only_the_error_type(self):
        with tempfile.TemporaryDirectory() as lake:
            report = capture(FakeHttp(), ["youtube"], {}, lake, TODAY)
        self.assertEqual(report["channels"]["youtube"], {"error": "KeyError"})

    def test_secrets_never_reach_the_report(self):
        with tempfile.TemporaryDirectory() as lake:
            out = io.StringIO()
            with contextlib.redirect_stdout(out), mock.patch.dict(os.environ, ENV):
                code = main(["--data-lake-uri", lake], http=FakeHttp(), today=TODAY)
        self.assertEqual(code, 0)
        for value in ENV.values():
            self.assertNotIn(value, out.getvalue())
        self.assertNotIn("atok", out.getvalue())

    def test_require_cloud_refuses_a_local_lake(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = main(["--data-lake-uri", "/tmp/x", "--require-cloud"], http=FakeHttp(), today=TODAY)
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out.getvalue())["error"], "LakeUriNotConfigured")

    def test_partial_run_exits_2(self):
        with tempfile.TemporaryDirectory() as lake:
            with contextlib.redirect_stdout(io.StringIO()), mock.patch.dict(os.environ, ENV):
                code = main(["--data-lake-uri", lake], http=FakeHttp(fail_youtube=True), today=TODAY)
        self.assertEqual(code, 2)

    def test_http_client_refuses_other_hosts(self):
        with self.assertRaises(ChannelError):
            http_client()("https://example.com/x", {}, None)


def video(vid, privacy="public"):
    return {"id": vid, "statistics": {"viewCount": "1"}, "status": {"privacyStatus": privacy}}


def youtube_sources(lake):
    return sorted({part.split("=", 1)[1] for path in Path(lake).rglob("*") if path.is_file()
                   for part in path.relative_to(lake).parts if part.startswith("source=youtube")})


REAL_TODAY = dt.datetime.now(dt.timezone.utc).date()  # ingest_date comes from the clock
# so the videos' dates do too: fixed ones leave the 90-day window one day (v2 did on 2026-12-31)
RECENT = {"items": [
    {"contentDetails": {"videoId": vid, "videoPublishedAt": f"{REAL_TODAY - dt.timedelta(days=age)}T00:00:00Z"}}
    for vid, age in (("v3", 9), ("v2", 59))
]}


class RetentionTest(unittest.TestCase):
    """C6: stored YouTube history is re-checked every run and deleted when gone or not authorized."""

    def setUp(self):
        # These runs use the real date, so the fixed upload dates would leave the 90-day window one by one.
        recent = {"v3": 10, "v2": 60}
        items = [{"contentDetails": {"videoId": vid, "videoPublishedAt": f"{REAL_TODAY - dt.timedelta(days=age)}T00:00:00Z"}}
                 for vid, age in recent.items()]
        patch = mock.patch.dict(PLAYLIST_P1, {"items": items})
        patch.start()
        self.addCleanup(patch.stop)

    def seed(self, lake):
        capture(FakeHttp(playlist=RECENT), ["youtube"], ENV, lake, REAL_TODAY)
        return youtube_sources(lake)

    def test_each_video_is_its_own_source(self):
        with tempfile.TemporaryDirectory() as lake:
            sources = self.seed(lake)
        self.assertEqual(sources, ["youtube", cc.video_source("v2"), cc.video_source("v3")])
        self.assertNotEqual(cc.video_source("Ab"), cc.video_source("ab"))

    def test_old_stored_video_is_rechecked_and_kept_while_public(self):
        with tempfile.TemporaryDirectory() as lake:
            self.seed(lake)
            # v2 left the 90-day walk but is still public: asked again, kept
            http = FakeHttp(playlist={"items": [RECENT["items"][0]]})
            report = capture(http, ["youtube"], ENV, lake, REAL_TODAY)
            sources = youtube_sources(lake)
        asked = [c[0] for c in http.calls if "/videos?" in c[0]]
        self.assertTrue(any("v2" in u for u in asked))
        self.assertIn(cc.video_source("v2"), sources)
        self.assertEqual(report["channels"]["youtube"]["retention"]["deleted_videos"], 0)

    def test_gone_or_private_video_loses_every_object(self):
        with tempfile.TemporaryDirectory() as lake:
            self.seed(lake)
            http = FakeHttp(videos=[video("v3", "private")], playlist=RECENT)  # v2 deleted, v3 made private
            report = capture(http, ["youtube"], ENV, lake, REAL_TODAY)
            sources = youtube_sources(lake)
        self.assertEqual(sources, ["youtube"])
        self.assertEqual(report["channels"]["youtube"]["retention"]["deleted_videos"], 2)

    def test_token_failure_under_30_days_deletes_nothing(self):
        with tempfile.TemporaryDirectory() as lake:
            before = self.seed(lake)
            report = capture(FakeHttp(fail_youtube=True), ["youtube"], ENV, lake, REAL_TODAY + dt.timedelta(days=29))
            after = youtube_sources(lake)
        self.assertEqual(before, after)
        self.assertEqual(report["status"], "partial")

    def test_token_failure_at_30_days_purges_youtube_only(self):
        with tempfile.TemporaryDirectory() as lake:
            self.seed(lake)
            capture(FakeHttp(), ["line_oa"], ENV, lake, TODAY)
            report = capture(FakeHttp(fail_youtube=True), ["youtube"], ENV, lake, REAL_TODAY + dt.timedelta(days=30))
            sources = youtube_sources(lake)
            line_left = [p for p in Path(lake).rglob("*") if p.is_file() and "source=line_oa" in str(p)]
        self.assertEqual(sources, [])
        self.assertTrue(line_left)
        self.assertEqual(report["channels"]["youtube"]["error"], "ChannelError")
        self.assertTrue(report["channels"]["youtube"]["retention"]["purged"])

    def test_dry_run_deletes_nothing(self):
        with tempfile.TemporaryDirectory() as lake:
            before = self.seed(lake)
            capture(FakeHttp(videos=[], playlist=RECENT), ["youtube"], ENV, lake, REAL_TODAY, dry_run=True)
            capture(FakeHttp(fail_youtube=True), ["youtube"], ENV, lake, REAL_TODAY + dt.timedelta(days=40), dry_run=True)
            after = youtube_sources(lake)
        self.assertEqual(before, after)

    def test_cloud_delete_needs_the_write_switch(self):
        from data_lake.storage import ObjectStore, StorageError
        store = ObjectStore("s3://bucket/prefix")
        with mock.patch.dict(os.environ, {"DATA_LAKE_S3_ENDPOINT": "https://x.r2.cloudflarestorage.com"}, clear=False):
            os.environ.pop("DATA_LAKE_CLOUD_WRITE_ENABLED", None)
            with mock.patch.object(store, "_run_aws") as run:
                with self.assertRaises(StorageError):
                    store.delete_key("a/b")
                run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
