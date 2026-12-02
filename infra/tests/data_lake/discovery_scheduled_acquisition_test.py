"""Offline contract checks for the local Discovery acquisition runner."""

from __future__ import annotations

from contextlib import ExitStack
import importlib.util
import json
import logging
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
RUNNER = ROOT / "infra/scripts/discovery/run_scheduled_acquisition.py"
SPEC = importlib.util.spec_from_file_location("run_scheduled_acquisition", RUNNER)
assert SPEC and SPEC.loader
scheduled = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = scheduled
SPEC.loader.exec_module(scheduled)


class DiscoveryScheduledAcquisitionTests(unittest.TestCase):
    def test_latest_scheduled_result_records_committed_counts_and_failures(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as cleanup:
            root = Path(tmp)
            portfolio = root / "portfolio.py"
            status_file = root / "data" / "control" / "discovery-portfolio-scheduled.json"
            logger = logging.getLogger("discovery.scheduled_acquisition")
            cleanup.callback(self._close_log, logger)

            payload = {
                "contract": "discovery.portfolio.v1",
                "command": "acquire",
                "partial": False,
                "sources": [{"source_id": "private-source", "status": "captured", "count": 0}],
                "items": [{"payload": "private-test-response"}],
            }
            with mock.patch.multiple(scheduled, ROOT=root, PORTFOLIO=portfolio,
                                     LOG_FILE=root / "scheduled.log"), mock.patch.object(
                                         scheduled, "STATUS_FILE", status_file, create=True):
                portfolio.write_text(f"print({json.dumps(json.dumps(payload))})\n", encoding="utf-8")
                self.assertEqual(scheduled.main(), 0)
                self.assertTrue(status_file.is_file(), "scheduled runner must publish its latest result")
                report = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual(report, {
                    "contract": "discovery.scheduled-acquisition.v1", "status": "ok",
                    "started_at": report["started_at"], "finished_at": report["finished_at"],
                    "sources": 1, "captured": 1, "exit_code": 0,
                })
                self.assertLessEqual(report["started_at"], report["finished_at"])

                payload["partial"] = True
                payload["sources"].append({"status": "unavailable", "error": "private-test-response"})
                portfolio.write_text(f"print({json.dumps(json.dumps(payload))})\n", encoding="utf-8")
                self._close_log(logger)
                self.assertEqual(scheduled.main(), 1)
                report = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual((report["status"], report["sources"], report["captured"], report["exit_code"]),
                                 ("failed", 2, 1, 1))
                self.assertNotIn("private", status_file.read_text(encoding="utf-8"))

                portfolio.write_text("print('private invalid output')\n", encoding="utf-8")
                self._close_log(logger)
                self.assertEqual(scheduled.main(), 1)
                report = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual((report["status"], report["sources"], report["captured"], report["exit_code"]),
                                 ("failed", 0, 0, 1))

                portfolio.write_text("import sys\nsys.stdout.buffer.write(bytes([255]))\n", encoding="utf-8")
                self._close_log(logger)
                self.assertEqual(scheduled.main(), 1)
                self.assertEqual(json.loads(status_file.read_text(encoding="utf-8"))["status"], "failed")

                portfolio.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")
                self._close_log(logger)
                with mock.patch.object(scheduled, "ACQUISITION_TIMEOUT_SECONDS", 0.1):
                    self.assertEqual(scheduled.main(), 124)
                report = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual((report["status"], report["sources"], report["captured"], report["exit_code"]),
                                 ("failed", 0, 0, 124))

    def test_child_timeout_leaves_time_to_publish_before_windows_ends_task(self) -> None:
        self.assertLessEqual(scheduled.ACQUISITION_TIMEOUT_SECONDS, 3 * 60 * 60 - 60)

    @staticmethod
    def _close_log(logger: logging.Logger) -> None:
        for handler in list(logger.handlers):
            handler.close()
            logger.removeHandler(handler)

    def test_summary_keeps_counts_and_failed_source_ids_without_payloads(self) -> None:
        payload = {
            "contract": "discovery.portfolio.v1",
            "command": "acquire",
            "partial": True,
            "sources": [
                {"source_id": "first-source", "status": "captured", "count": 4},
                {"source_id": "second-source", "status": "captured", "count": 2},
                {
                    "source_id": "third-source",
                    "status": "unavailable",
                    "error": "PRIVATE_RESPONSE_BODY_SHOULD_NOT_BE_LOGGED",
                },
            ],
        }

        summary = scheduled.summarize_result(payload)

        self.assertIn("sources=3", summary)
        self.assertIn("captured=2", summary)
        self.assertIn("unavailable=1", summary)
        self.assertIn("third-source", summary)
        self.assertNotIn("PRIVATE_RESPONSE_BODY_SHOULD_NOT_BE_LOGGED", summary)

    def test_summary_handles_empty_source_set(self) -> None:
        self.assertIn("sources=0", scheduled.summarize_result({"sources": []}))

    def test_log_timestamps_are_utc_as_the_z_suffix_claims(self) -> None:
        # The format string ends the timestamp with "Z"; the converter must be set on the
        # Formatter (a handler attribute is ignored), or local time is written as UTC.
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(
            scheduled, "LOG_FILE", Path(tmp) / "logs" / "scheduled.log"
        ):
            logger = scheduled.configure_logger()
            try:
                formatter = logger.handlers[0].formatter
                assert formatter is not None
                record = logging.LogRecord("t", logging.INFO, __file__, 1, "msg", None, None)
                record.created = 0.0
                record.msecs = 0.0
                self.assertTrue(formatter.format(record).startswith("1970-01-01 00:00:00,000Z"))
            finally:
                for handler in list(logger.handlers):
                    handler.close()
                logger.handlers.clear()


if __name__ == "__main__":
    unittest.main()
