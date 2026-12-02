#!/usr/bin/env python3
"""Commit evidence for both private Telegram Bronze datasets."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))
from data_lake.ingest import ingest_payload  # noqa: E402

COMMAND = ROOT / "infra" / "scripts" / "data_lake" / "telegram_bronze.py"


class TelegramBronzeEvidenceTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.lake = self.home / "lake"

    def ingest(self, scope="channels", message=1, received_at="2026-10-22T10:00:00Z"):
        dataset = "channel-posts" if scope == "channels" else "personal-messages"
        row = {"id": str(message), "text": "fixture private message", "date": "2026-01-01T00:00:00Z"}
        raw = (json.dumps(row) + "\n").encode()
        with patch("data_lake.ingest.utc_now", return_value=received_at):
            return ingest_payload(raw, [row], source=f"telegram-{scope}",
                                  domain="communication", dataset=dataset,
                                  data_lake_uri=str(self.lake), input_format="jsonl")

    def evidence(self, scope="channels"):
        result = subprocess.run(
            [sys.executable, str(COMMAND), "--scope", scope, "--lake", str(self.lake)],
            text=True, capture_output=True, check=False, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertNotIn(str(self.home), result.stdout)
        self.assertNotIn("fixture private message", result.stdout)
        return json.loads(result.stdout)

    def test_latest_committed_receipt_is_reported_for_both_scopes(self):
        for scope in ("personal", "channels"):
            with self.subTest(scope=scope):
                self.ingest(scope=scope, message=2, received_at="2026-10-23T12:00:00Z")
                self.ingest(scope=scope, message=1)
                proof = self.evidence(scope)
                self.assertEqual(proof["contract"], "solo-empire.telegram-bronze.v1")
                self.assertEqual((proof["scope"], proof["status"]), (scope, "observed"))
                self.assertEqual((proof["received_at"], proof["record_count"]), ("2026-10-23T12:00:00Z", 1))

    def test_absent_store_and_orphan_parts_have_no_observation(self):
        self.assertEqual(self.evidence()["reason"], "lake_unavailable")
        result = self.ingest()
        (self.lake / result["manifest_key"]).unlink()
        self.assertTrue((self.lake / result["bronze_key"]).is_file())
        proof = self.evidence()
        self.assertEqual((proof["status"], proof["reason"]), ("pending", "no_commits"))

    def test_missing_latest_bronze_does_not_fall_back_to_an_older_batch(self):
        self.ingest()
        newer = self.ingest(message=2, received_at="2026-10-23T12:00:00Z")
        (self.lake / newer["bronze_key"]).unlink()
        proof = self.evidence()
        self.assertEqual((proof["status"], proof["reason"]), ("failed", "object_missing"))
        self.assertIsNone(proof["received_at"])

    def test_object_size_mismatch_is_not_a_successful_observation(self):
        result = self.ingest()
        (self.lake / result["bronze_key"]).write_bytes(b"truncated fixture")
        proof = self.evidence()
        self.assertEqual((proof["status"], proof["reason"]), ("failed", "object_size_mismatch"))

    def test_references_cannot_redirect_the_probe_to_an_external_file(self):
        result = self.ingest()
        artifact = self.lake / result["raw_key"]
        outside = self.home / "outside"
        artifact.rename(outside)
        artifact.symlink_to(outside)
        proof = self.evidence()
        self.assertEqual((proof["status"], proof["reason"]), ("failed", "unsafe_path"))

    def test_probe_never_opens_a_payload(self):
        from data_lake.telegram_bronze import observe

        result = self.ingest()
        artifacts = {self.lake / result[key] for key in ("raw_key", "bronze_key")}
        open_path = Path.open

        def refuse_payload(path, *args, **kwargs):
            self.assertNotIn(path, artifacts)
            return open_path(path, *args, **kwargs)

        with patch.object(Path, "open", refuse_payload):
            self.assertEqual(observe(self.lake, "channels")["status"], "observed")


if __name__ == "__main__":
    unittest.main()
