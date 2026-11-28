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
    def __init__(self, line_status=None, fail_youtube=False):
        self.calls: list[tuple[str, dict, dict | None]] = []
        self.line_status = line_status or {}
        self.fail_youtube = fail_youtube

    def __call__(self, url, headers, form=None):
        self.calls.append((url, headers, form))
        if url == GOOGLE_TOKEN_URL:
            if self.fail_youtube:
                raise ChannelError("HTTP 400")
            return {"access_token": "atok"}
        if "/channels?" in url:
            return channel()
        if "/playlistItems?" in url:
            return PLAYLIST_P2 if "pageToken=P2" in url else PLAYLIST_P1
        if "/videos?" in url:
            return VIDEOS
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

    def test_youtube_is_refused_until_retention_is_built(self):
        with tempfile.TemporaryDirectory() as lake:
            report = capture(FakeHttp(), ["youtube"], ENV, lake, TODAY)
        self.assertEqual(report["channels"]["youtube"], {"error": "YouTubeRetentionNotBuilt"})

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


@mock.patch.object(cc, "YOUTUBE_RETENTION_BUILT", True)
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


if __name__ == "__main__":
    unittest.main()
