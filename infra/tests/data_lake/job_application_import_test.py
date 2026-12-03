from __future__ import annotations
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timezone, timedelta
from pathlib import Path
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[2] / 'scripts/opportunities/import_job_applications.py'
SPEC = importlib.util.spec_from_file_location('job_application_import', SCRIPT)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)


class ConfirmedApplicationImportTests(unittest.TestCase):
    def row(self):
        now = datetime.now(timezone.utc)
        return dict(schema_version='confirmed-application.v1', status='submitted',
                    url='https://example.test/jobs/123', company='Fixture', title='Engineer',
                    submitted_at=now.isoformat(), followup_date=(now.date()+timedelta(days=7)).isoformat(),
                    receipt_sha256='a'*64, resume_sha256='b'*64,
                    cover_letter_sha256='c'*64, packet_sha256='d'*64)

    def tracker(self):
        return ('# Application Tracker\n\n## Current applications\n\n'
                '| Application ID | Opportunity ID | Platform | Company | Role | Applied date | Status | Follow-up date | Notes |\n'
                '|---|---|---|---|---|---|---|---|---|\n' + module.PLACEHOLDER +
                '\n\n## Application status values\n\nKeep this content.\n')

    def test_receipt_required_and_drafts_rejected(self):
        for overrides in [dict(status='prepared'), dict(receipt_sha256=''), dict(url='http://example.test')]:
            with self.assertRaises(ValueError):
                module.validate([{**self.row(), **overrides}])

    def test_import_is_idempotent_and_preserves_tracker(self):
        changed, count = module.render_import(self.tracker(), [self.row()])
        self.assertEqual(count, 1)
        self.assertNotIn(module.PLACEHOLDER, changed)
        self.assertIn('Keep this content.', changed)
        repeated, count = module.render_import(changed, [self.row()])
        self.assertEqual(count, 0)
        self.assertEqual(repeated, changed)

    def test_table_escape_and_empty_import(self):
        changed, count = module.render_import(self.tracker(), [])
        self.assertEqual(changed, self.tracker())
        row = {**self.row(), 'title': 'Engineer | <script>\ntext'}
        changed, count = module.render_import(self.tracker(), [row])
        self.assertIn('Engineer \\| &lt;script&gt; text', changed)

    def run_import(self, export, *args, tracker_root=None):
        env = os.environ.copy()
        env.pop('SOLO_OPPORTUNITIES_ROOT', None)
        if tracker_root is not None:
            env['SOLO_OPPORTUNITIES_ROOT'] = str(tracker_root)
        return subprocess.run(
            [sys.executable, str(SCRIPT), '--input', str(export), *map(str, args)],
            env=env, capture_output=True, text=True, timeout=10,
        )

    def test_cli_requires_an_explicit_tracker(self):
        with tempfile.TemporaryDirectory() as temp:
            export = Path(temp) / 'applications.json'
            export.write_text(json.dumps([self.row()]), encoding='utf-8')
            result = self.run_import(export, '--apply')
        self.assertEqual(result.returncode, 2)
        self.assertIn('--tracker or SOLO_OPPORTUNITIES_ROOT', result.stderr)

    def test_cli_previews_and_imports_into_the_selected_tracker(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            export = root / 'applications.json'
            export.write_text(json.dumps([self.row()]), encoding='utf-8')
            legacy = root / 'docs/applications/JOB-TRACKER.md'
            legacy.parent.mkdir(parents=True)
            legacy.write_text(self.tracker(), encoding='utf-8')
            tracker = root / 'my-private-tracker.md'
            tracker.write_text(self.tracker(), encoding='utf-8')
            preview = self.run_import(export, '--tracker', tracker, tracker_root=root)
            self.assertEqual(preview.returncode, 0, preview.stderr)
            self.assertEqual(json.loads(preview.stdout), {'new_confirmed_applications': 1, 'applied': False})
            self.assertEqual(tracker.read_text(encoding='utf-8'), self.tracker())
            first = self.run_import(export, '--tracker', tracker, '--apply', tracker_root=root)
            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(json.loads(first.stdout), {'new_confirmed_applications': 1, 'applied': True})
            again = self.run_import(export, '--tracker', tracker, '--apply')
            self.assertEqual(again.returncode, 0, again.stderr)
            self.assertEqual(json.loads(again.stdout), {'new_confirmed_applications': 0, 'applied': False})
            self.assertIn('Engineer', tracker.read_text(encoding='utf-8'))
            self.assertEqual(legacy.read_text(encoding='utf-8'), self.tracker())
            former_route = self.run_import(export, '--apply', tracker_root=root)
            self.assertEqual(former_route.returncode, 0, former_route.stderr)
            self.assertIn('Engineer', legacy.read_text(encoding='utf-8'))

    def test_cli_rejects_malformed_rows_without_a_traceback_or_write(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            export = root / 'applications.json'
            export.write_text(json.dumps([self.row(), None]), encoding='utf-8')
            tracker = root / 'tracker.md'
            tracker.write_text(self.tracker(), encoding='utf-8')
            result = self.run_import(export, '--tracker', tracker, '--apply')
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout.strip(), 'Import blocked: invalid export or tracker structure')
            self.assertEqual(result.stderr, '')
            self.assertEqual(tracker.read_text(encoding='utf-8'), self.tracker())

    def test_cli_preserves_the_tracker_when_another_import_holds_the_lock(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            export = root / 'applications.json'
            export.write_text(json.dumps([self.row()]), encoding='utf-8')
            tracker = root / 'tracker.md'
            tracker.write_text(self.tracker(), encoding='utf-8')
            with module.acquire_lock(root / '.tracker.md.import.lock'):
                result = self.run_import(export, '--tracker', tracker, '--apply')
                self.assertEqual(result.returncode, 2)
                self.assertIn('holds the tracker lock', result.stdout)
                self.assertEqual(tracker.read_text(encoding='utf-8'), self.tracker())
            retry = self.run_import(export, '--tracker', tracker, '--apply')
            self.assertEqual(retry.returncode, 0, retry.stderr)
            self.assertIn('Engineer', tracker.read_text(encoding='utf-8'))

    def test_failed_replace_keeps_the_tracker_and_discards_the_temporary_file(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            tracker = root / 'tracker.md'
            tracker.write_text(self.tracker(), encoding='utf-8')
            with mock.patch.object(Path, 'replace', side_effect=OSError('synthetic replace failure')):
                with self.assertRaises(OSError):
                    module.apply_import(tracker, [self.row()])
            self.assertEqual(tracker.read_text(encoding='utf-8'), self.tracker())
            self.assertEqual(sorted(item.name for item in root.iterdir()), ['.tracker.md.import.lock', 'tracker.md'])


if __name__ == '__main__':
    unittest.main()
