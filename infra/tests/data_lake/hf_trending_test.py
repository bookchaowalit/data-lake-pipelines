#!/usr/bin/env python3
"""Offline tests for the Hugging Face trending snapshot (spec: docs/specs/hf-trending.md)."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake.hf_trending import API, HubError, capture, collect, http_fetch, main  # noqa: E402
from data_lake.ingest import ingest_records  # noqa: E402

MODEL = {
    "id": "org/model-a",
    "modelId": "org/model-a",
    "trendingScore": 900,
    "likes": 10,
    "downloads": 5,
    "pipeline_tag": "text-generation",
    "library_name": "transformers",
    "tags": [f"t{i}" for i in range(40)],
    "createdAt": "2026-11-01T00:00:00Z",
    "private": False,
}
DATASET = {
    "id": "org/data-b",
    "author": "org",
    "trendingScore": 50,
    "likes": 2,
    "downloads": 9,
    "description": "long free text that must not land",
    "cardData": {"x": 1},
    "gated": False,
    "lastModified": "2026-11-10T00:00:00Z",
    "private": False,
}
SPACE = {
    "id": "user/space-c",
    "trendingScore": 7,
    "likes": 1,
    "sdk": "gradio",
    "private": False,
}
PRIVATE = dict(MODEL, id="org/hidden", private=True)


class FakeHub:
    def __init__(self, fail: bool = False):
        self.fail = fail
        self.calls: list[str] = []

    def __call__(self, url: str):
        self.calls.append(url)
        if self.fail:
            raise HubError("HTTP 503")
        if "/models?" in url:
            return [MODEL, PRIVATE]
        if "/datasets?" in url:
            return [DATASET]
        return [SPACE]


class CollectTests(unittest.TestCase):
    def test_rows_are_trimmed_and_ranked(self):
        rows = collect(FakeHub(), "2026-11-12")
        self.assertEqual(
            set(rows),
            {"hf_trending_models", "hf_trending_datasets", "hf_trending_spaces"},
        )
        model = rows["hf_trending_models"]
        self.assertEqual(len(model), 1)  # private dropped
        self.assertEqual(model[0]["id"], "model:org/model-a@2026-11-12")
        self.assertEqual(model[0]["rank"], 1)
        self.assertEqual(model[0]["author"], "org")
        self.assertEqual(len(model[0]["tags"]), 20)
        blob = json.dumps(rows)
        self.assertNotIn("long free text", blob)
        self.assertNotIn("cardData", blob)
        self.assertEqual(rows["hf_trending_spaces"][0]["sdk"], "gradio")

    def test_fetch_refuses_other_hosts(self):
        fetch = http_fetch()
        for url in ("file:///etc/passwd", "https://evil.example/api/models"):
            with self.assertRaises(HubError):
                fetch(url)
        self.assertTrue(API.startswith("https://huggingface.co/"))


class EdgeTests(unittest.TestCase):
    def test_same_name_across_kinds_gets_distinct_ids(self):
        same = {"id": "org/same", "trendingScore": 1, "private": False}
        rows = collect(lambda url: [same], "2026-11-12")
        ids = {r[0]["id"] for r in rows.values()}
        self.assertEqual(len(ids), 3)

    def test_empty_list_is_an_error(self):
        with self.assertRaises(HubError):
            collect(lambda url: [], "2026-11-12")

    def test_malformed_and_duplicate_public_items_fail_before_capture(self):
        invalid_lists = {
            "not an object": [MODEL, None],
            "duplicate": [MODEL, dict(MODEL)],
            "numeric id": [dict(MODEL, id=23)],
            "id with whitespace": [MODEL, dict(MODEL, id=" org/model-a ")],
            "string tags": [dict(MODEL, tags="nlp")],
            "object likes": [dict(MODEL, likes={"count": 1})],
            "non-finite score": [dict(MODEL, trendingScore=float("nan"))],
            "object author": [dict(MODEL, author={})],
        }
        for case, invalid in invalid_lists.items():
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:

                def fetch(url):
                    return invalid if "/spaces?" in url else FakeHub()(url)

                with self.assertRaises(HubError):
                    capture(fetch, tmp, snapshot_date="2026-11-12")
                self.assertEqual(list(Path(tmp).iterdir()), [])


class CaptureTests(unittest.TestCase):
    def test_capture_then_same_day_rerun_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = capture(FakeHub(), tmp, snapshot_date="2026-11-12")
            self.assertTrue(all(d["new"] for d in first["datasets"].values()))
            self.assertTrue(
                all(
                    d["verified_snapshot_date"] == "2026-11-12"
                    for d in first["datasets"].values()
                )
            )
            self.assertTrue(
                any(
                    "domain=market-intelligence" in str(p)
                    for p in Path(tmp).rglob("*.parquet")
                )
            )
            second = capture(FakeHub(), tmp, snapshot_date="2026-11-12")
            self.assertFalse(any(d["new"] for d in second["datasets"].values()))
            self.assertTrue(
                all(
                    d["verified_snapshot_date"] == "2026-11-12"
                    for d in second["datasets"].values()
                )
            )
            third = capture(FakeHub(), tmp, snapshot_date="2026-11-13")
            self.assertTrue(all(d["new"] for d in third["datasets"].values()))
            self.assertTrue(
                all(
                    d["verified_snapshot_date"] == "2026-11-13"
                    for d in third["datasets"].values()
                )
            )

    def test_missing_bronze_part_after_commit_fails_capture(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            contextlib.redirect_stdout(io.StringIO()) as out,
        ):

            def drop_part(rows, **kwargs):
                result = ingest_records(rows, **kwargs)
                (Path(tmp) / result["bronze_key"]).unlink()
                return result

            with patch("data_lake.hf_trending.ingest_records", side_effect=drop_part):
                self.assertEqual(main(["--data-lake-uri", tmp], fetch=FakeHub()), 2)
            self.assertEqual(
                json.loads(out.getvalue()),
                {"status": "error", "error": "BronzeVerificationError"},
            )

    def test_valid_checksum_with_wrong_snapshot_contents_fails_capture(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        for column, replacement in (
            ("event_time", "2026-11-11"),
            ("payload_json", "{}"),
        ):
            with (
                self.subTest(column=column),
                tempfile.TemporaryDirectory() as tmp,
                contextlib.redirect_stdout(io.StringIO()) as out,
            ):

                def change_snapshot(rows, **kwargs):
                    result = ingest_records(rows, **kwargs)
                    bronze = Path(tmp) / result["bronze_key"]
                    table = pq.ParquetFile(bronze).read()
                    table = table.set_column(
                        table.schema.get_field_index(column),
                        column,
                        pa.array([replacement] * table.num_rows),
                    )
                    pq.write_table(table, bronze)
                    body = bronze.read_bytes()
                    manifest_path = Path(tmp) / result["manifest_key"]
                    manifest = json.loads(manifest_path.read_text())
                    manifest["bronze"].update(
                        bytes=len(body), sha256=hashlib.sha256(body).hexdigest()
                    )
                    manifest_path.write_text(json.dumps(manifest))
                    return result

                with patch(
                    "data_lake.hf_trending.ingest_records", side_effect=change_snapshot
                ):
                    code = main(
                        ["--data-lake-uri", tmp, "--snapshot-date", "2026-11-12"],
                        fetch=FakeHub(),
                    )
                self.assertEqual(code, 2)
                self.assertEqual(
                    json.loads(out.getvalue()),
                    {"status": "error", "error": "BronzeVerificationError"},
                )

    def test_errors_exit_2(self):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            self.assertEqual(
                main(["--data-lake-uri", tmp], fetch=FakeHub(fail=True)), 2
            )
            self.assertEqual(main(["--data-lake-uri", ""], fetch=FakeHub()), 2)
            self.assertEqual(
                main(["--data-lake-uri", tmp, "--require-cloud"], fetch=FakeHub()), 2
            )
            self.assertEqual(
                main(
                    ["--data-lake-uri", tmp, "--snapshot-date", "12-11-2026"],
                    fetch=FakeHub(),
                ),
                2,
            )
        self.assertIn("HubError", out.getvalue())
        self.assertIn("LakeUriNotConfigured", out.getvalue())


@unittest.skipUnless(
    shutil.which("bash") and shutil.which("jq"), "workflow shell requires bash and jq"
)
class WorkflowEvidenceTests(unittest.TestCase):
    def test_heartbeat_reports_only_a_verified_snapshot(self):
        jobs = yaml.safe_load((ROOT / ".github/workflows/hf-trending.yml").read_text())[
            "jobs"
        ]
        self.assertEqual(
            jobs["capture"]["outputs"]["bronze_evidence"],
            "${{ steps.capture.outputs.bronze_evidence }}",
        )
        capture_script = next(
            step["run"]
            for step in jobs["capture"]["steps"]
            if step.get("id") == "capture"
        )
        heartbeat = jobs["heartbeat"]["steps"][0]
        self.assertEqual(
            heartbeat["env"]["BRONZE_EVIDENCE"],
            "${{ needs.capture.outputs.bronze_evidence }}",
        )
        heartbeat_script = heartbeat["run"]
        day = "2026-12-02"
        names = ["hf_trending_models", "hf_trending_datasets", "hf_trending_spaces"]
        for captured, readback in (
            (day, day),
            (day, "2026-12-01"),
            ("2026-12-01", "2026-12-01"),
        ):
            verified = captured == readback == day
            with (
                self.subTest(captured=captured, readback=readback),
                tempfile.TemporaryDirectory() as tmp,
            ):
                fixture = Path(tmp)
                report = {
                    "status": "captured",
                    "snapshot_date": captured,
                    "datasets": {
                        name: {"records": 2, "verified_snapshot_date": readback}
                        for name in names
                    },
                }
                runtime = fixture / ".venv" / "bin"
                runtime.mkdir(parents=True)
                python_stub = runtime / "python"
                python_stub.write_text(
                    "#!/usr/bin/env bash\n"
                    '[[ "$#" == 4 && "$1" == infra/scripts/data_lake/hf_trending.py && '
                    '"$2" == --require-cloud && "$3" == --snapshot-date && "$4" == "$FIXTURE_DAY" ]] || exit 92\n'
                    'printf "%s\\n" "$FIXTURE_REPORT"\n',
                )
                python_stub.chmod(0o700)
                date_stub = runtime / "date"
                date_stub.write_text(f'#!/usr/bin/env bash\nprintf "%s\\n" "{day}"\n')
                date_stub.chmod(0o700)
                curl_stub = runtime / "curl"
                curl_stub.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "${@: -1}"\n')
                curl_stub.chmod(0o700)
                output = fixture / "outputs"
                output.touch()
                env = {
                    **os.environ,
                    "RUNNER_TEMP": tmp,
                    "GITHUB_OUTPUT": str(output),
                    "GITHUB_STEP_SUMMARY": str(fixture / "summary"),
                    "FIXTURE_DAY": day,
                    "FIXTURE_REPORT": json.dumps(report),
                    "PATH": f"{runtime}:{os.environ['PATH']}",
                }
                result = subprocess.run(
                    ["bash", "-ec", capture_script],
                    cwd=tmp,
                    env=env,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0 if verified else 2, result.stderr)
                fields = dict(
                    line.split("=", 1) for line in output.read_text().splitlines()
                )
                sent = subprocess.run(
                    ["bash", "-ec", heartbeat_script],
                    cwd=tmp,
                    text=True,
                    capture_output=True,
                    check=True,
                    env={
                        **env,
                        "CODE": fields.get("exit_code", ""),
                        "BRONZE_EVIDENCE": fields.get("bronze_evidence", ""),
                        "HEARTBEAT_TOKEN": "fixture",
                    },
                )
                payload = json.loads(sent.stdout)
                self.assertIs(payload["ok"], verified)
                if verified:
                    self.assertEqual(
                        payload["bronze_snapshot"],
                        {
                            "snapshot_date": day,
                            "datasets": {name: 2 for name in names},
                        },
                    )
                else:
                    self.assertEqual(payload, {"ok": False, "failed": ["hf-trending"]})


if __name__ == "__main__":
    unittest.main()
