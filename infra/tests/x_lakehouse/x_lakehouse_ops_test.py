#!/usr/bin/env python3
"""Tests for the cron's hook problem alert (scheduled._issues / _ops_alert). Telegram is mocked."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from x_lakehouse import meta, scheduled  # noqa: E402
from x_lakehouse.config import Config  # noqa: E402

TG = {"TELEGRAM_NOTI_BOT_TOKEN": "b", "TELEGRAM_NOTI_CHAT_ID": "1"}


class IssueTests(unittest.TestCase):
    def test_every_hook_problem_becomes_one_short_line(self):
        events = [
            {"event": "drain", "rows": 5},
            {"event": "digest", "mode": "send", "reports": [
                {"digest_id": "midday:2026-11-10", "status": "sent", "ai": False,
                 "fallback_reason": "answer names a host that is not in the facts"},
                {"digest_id": "daily:2026-11-10", "status": "unknown"},
                {"digest_id": "morning:2026-11-11", "status": "sent", "ai": True, "fallback_reason": None},
                {"digest_id": "weekly:2026-11-09", "status": "already_sent_or_sending"}]},
            {"event": "weekly", "week": "2026-W45", "triage": "error: gateway http 502"},
            {"event": "gold", "ok": False, "errors": {"03_topic_count_spikes": "IOException"}},
            {"event": "bi", "mode": "deploy", "status": "error", "error": "PagesError"},
            {"event": "digest", "mode": "send", "status": "error",
             "error": "OperationalError: connection to server at db.secret.host failed"},
        ]
        self.assertEqual(scheduled._issues(events), [
            "digest midday:2026-11-10: facts-only (answer names a host that is not in the facts)",
            "digest daily:2026-11-10: unknown",
            "weekly 2026-W45: triage error: gateway http 502",
            "gold: failed ['03_topic_count_spikes']",
            "bi: error PagesError",
            "digest: error OperationalError",  # the type only, never the library text
        ])

    def test_provider_auth_fallback_is_left_to_the_streak_alert(self):
        events = [{"event": "digest", "mode": "send", "reports": [
            {"digest_id": "midday:2026-11-17", "status": "sent", "ai": False,
             "fallback_reason": "gateway error provider_auth"},
            {"digest_id": "daily:2026-11-17", "status": "error", "ai": False,
             "fallback_reason": "gateway error provider_auth"}]}]
        self.assertEqual(scheduled._issues(events), ["digest daily:2026-11-17: error"])  # delivery still alerts

    def test_meta_step_problems_are_reported(self):
        events = [{"event": "meta", "mode": "write", "status": "error", "error": "OperationalError"},
                  {"event": "meta", "mode": "write", "labelling": "error ConfigError", "ocr_done": 0,
                   "retention": {"stale_landing": 2}},
                  {"event": "meta", "mode": "write", "labelling": "gateway_error", "retention": {"stale_landing": 0}},
                  {"event": "meta", "mode": "write", "labelling": "ok", "ocr_errors": 0, "retention": {"stale_landing": 0}},
                  {"event": "meta", "mode": "write", "landing": "error UniqueViolation", "ocr_errors": 3},
                  {"event": "meta", "mode": "write", "labelling": "invalid_answers"}]
        self.assertEqual(scheduled._issues(events), ["meta: error OperationalError", "meta labelling: error ConfigError",
                                                     "meta retention: stale landing left",
                                                     "meta labelling: gateway_error", "meta ocr: 3 failed",
                                                     "meta landing: error UniqueViolation",
                                                     "meta labelling: invalid_answers"])

    def test_a_clean_run_has_no_issues(self):
        events = [{"event": "digest", "reports": [{"digest_id": "m", "status": "sent", "ai": True}]},
                  {"event": "weekly", "week": "W", "analyses": "already_written", "triage": "already_written"},
                  {"event": "gold", "ok": True, "errors": {}}, {"event": "bi", "status": "deployed"}]
        self.assertEqual(scheduled._issues(events), [])


class AlertTests(unittest.TestCase):
    def setUp(self):
        scheduled._EVENTS.clear()
        self.addCleanup(scheduled._EVENTS.clear)

    def test_one_message_per_run_with_the_issue_lines(self):
        scheduled._EVENTS.append({"event": "bi", "status": "error", "error": "PagesError"})
        with mock.patch.object(scheduled.httpx, "post", return_value=mock.Mock(status_code=200)) as post, \
                mock.patch("builtins.print"):
            scheduled._ops_alert(Config(env=TG))
        self.assertEqual(post.call_count, 1)
        self.assertIn("• bi: error PagesError", post.call_args.kwargs["json"]["text"])

    def test_nothing_is_sent_without_issues_when_off_or_without_telegram(self):
        with mock.patch.object(scheduled.httpx, "post") as post, mock.patch("builtins.print"):
            scheduled._ops_alert(Config(env=TG))  # no issues
            scheduled._EVENTS.append({"event": "bi", "status": "error", "error": "X"})
            scheduled._ops_alert(Config(env=TG | {"X_LAKE_OPS_ALERT": "off"}))
            scheduled._ops_alert(Config(env={}))
        post.assert_not_called()
        self.assertEqual(scheduled._EVENTS[-1], {"event": "ops_alert", "status": "skipped", "issues": 1})


class MetaHeartbeatTests(unittest.TestCase):
    def setUp(self):
        scheduled._EVENTS.clear()
        self.addCleanup(scheduled._EVENTS.clear)

    def report(self, result):
        with (
            mock.patch.object(scheduled, "open_store", return_value=(object(), "")),
            mock.patch.object(scheduled.cur, "connect"),
            mock.patch.object(meta, "run", return_value=result),
            mock.patch.object(scheduled.httpx, "post") as post,
            mock.patch.dict("os.environ", {"HEARTBEAT_TOKEN": "fixture"}),
            mock.patch("builtins.print"),
        ):
            ok = scheduled._meta(Config(env={"X_LAKE_META": "write", "X_LAKE_DB_URL": "fixture"}))
            scheduled._heartbeat(ok)
        return ok, post.call_args.kwargs["json"]

    def test_meta_reports_idle_and_committed_parts_without_payload(self):
        for count, status in ((0, "idle"), (2, "processed")):
            with self.subTest(status=status):
                ok, body = self.report({"mode": "write", "landed": count, "invalid_parts": 0,
                                        "private_fixture": "simulated private capture"})
                self.assertTrue(ok)
                self.assertTrue(body["meta_intake"]["observed_at"].endswith("Z"))
                self.assertEqual(body["meta_intake"]["status"], status)
                self.assertEqual(body["meta_intake"]["parts_ingested"], count)
                self.assertEqual(body["meta_intake"]["invalid_parts"], 0)
                self.assertNotIn("simulated private capture", str(body))

    def test_rolled_back_curation_reports_failed_and_blocks_digest(self):
        ok, body = self.report({"mode": "write", "landed": 2, "invalid_parts": 0,
                                "landing": "error OperationalError"})
        self.assertFalse(ok)
        self.assertFalse(body["ok"])
        self.assertEqual(body["meta_intake"]["status"], "failed")
        self.assertIsNone(body["meta_intake"]["parts_ingested"])

    def test_invalid_parts_are_visible_without_blocking_valid_commits(self):
        ok, body = self.report({"mode": "write", "landed": 1, "invalid_parts": 2})
        self.assertTrue(ok)
        self.assertEqual(body["meta_intake"]["status"], "failed")
        self.assertEqual(body["meta_intake"]["parts_ingested"], 1)
        self.assertEqual(body["meta_intake"]["invalid_parts"], 2)
        self.assertEqual(scheduled._issues(scheduled._EVENTS), [])

    def test_a_telegram_failure_is_logged_without_the_url(self):
        scheduled._EVENTS.append({"event": "bi", "status": "error", "error": "X"})
        with mock.patch.object(scheduled.httpx, "post", side_effect=scheduled.httpx.ConnectError("x")), \
                mock.patch("builtins.print"):
            scheduled._ops_alert(Config(env=TG))
        self.assertEqual(scheduled._EVENTS[-1], {"event": "ops_alert", "status": "error", "error": "ConnectError",
                                                 "issues": 1})


if __name__ == "__main__":
    unittest.main()
