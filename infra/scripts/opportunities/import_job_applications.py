#!/usr/bin/env python3
"""Preview or import confirmed application metadata into an explicit local tracker.

Consumes the explicit confirmed_applications.json export from application_review.
No network, database, raw receipt contents, or application sends.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

SCRIPTS = Path(__file__).resolve().parents[1]
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.capture_lock import LockBusyError, acquire_lock  # noqa: E402

TRACKER_RELATIVE_PATH = Path('docs/applications/JOB-TRACKER.md')
PLACEHOLDER = '| — | — | — | — | No verified applications recorded in this tracker | — | — | — | Start from the central inventory after a real submission. |'


def validate(rows) -> list[dict]:
    if not isinstance(rows, list):
        raise ValueError('Expected confirmed application metadata list')
    confirmed, seen = [], set()
    for row in rows:
        if not isinstance(row, dict) or row.get('schema_version') != 'confirmed-application.v1' or row.get('status') != 'submitted':
            raise ValueError('Only confirmed-application.v1 submitted records can be imported')
        url = str(row.get('url', ''))
        parsed = urlsplit(url)
        if parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError('Invalid source URL')
        for field in ('receipt_sha256', 'resume_sha256', 'cover_letter_sha256', 'packet_sha256'):
            if not re.fullmatch('[a-f0-9]{64}', str(row.get(field, ''))):
                raise ValueError('Missing confirmed receipt/material hash')
        for field in ('company', 'title'):
            if not str(row.get(field, '')).strip():
                raise ValueError('Missing application identity')
        submitted = datetime.fromisoformat(row['submitted_at'])
        if submitted.tzinfo is None or submitted > datetime.now(timezone.utc):
            raise ValueError('Invalid submission time')
        if date.fromisoformat(row['followup_date']) < submitted.date():
            raise ValueError('Follow-up precedes submission')
        if url in seen:
            continue
        seen.add(url)
        confirmed.append(row)
    return confirmed


def render_import(content: str, rows: list[dict]) -> tuple[str, int]:
    additions = []
    def cell(value):
        return str(value).replace('\n', ' ').replace('\r', ' ').replace('|', '\\|').replace('<', '&lt;').replace('>', '&gt;')
    for row in validate(rows):
        app_id = 'APP-' + hashlib.sha256(row['url'].encode()).hexdigest()[:16]
        if f'`{app_id}`' in content:
            continue
        # Plain source URL in Notes avoids interpreting upstream text as Markdown links.
        notes = (f"source: {row['url']} ; resume: {row['resume_sha256'][:12]} ; "
                 f"cover: {row['cover_letter_sha256'][:12]} ; receipt: {row['receipt_sha256'][:12]} ; "
                 'next: check response and follow up')
        additions.append('| ' + ' | '.join(map(cell, [f'`{app_id}`', '—', 'ATS/manual', row['company'],
            row['title'], row['submitted_at'][:10], 'submitted', row['followup_date'], notes])) + ' |')
    if not additions:
        return content, 0
    marker = '\n## Application status values'
    if marker not in content or '| Application ID |' not in content:
        raise ValueError('Canonical tracker table structure changed; review before importing')
    before, after = content.split(marker, 1)
    before = before.replace(PLACEHOLDER + '\n', '').rstrip()
    return before + '\n' + '\n'.join(additions) + '\n\n' + marker.lstrip('\n') + after, len(additions)


def apply_import(tracker: Path, rows: list[dict]) -> int:
    lock = tracker.with_name(f'.{tracker.name}.import.lock')
    with acquire_lock(lock, timeout_seconds=1):
        updated, count = render_import(tracker.read_text(encoding='utf-8'), rows)
        if not count:
            return 0

        temporary = None
        try:
            with tempfile.NamedTemporaryFile('w', dir=tracker.parent, delete=False, encoding='utf-8') as handle:
                temporary = Path(handle.name)
                handle.write(updated)
            temporary.replace(tracker)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True, help='Explicit confirmed metadata export')
    parser.add_argument('--tracker', type=Path, help='Existing local tracker Markdown file')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    tracker = args.tracker
    if tracker is None:
        root = os.environ.get('SOLO_OPPORTUNITIES_ROOT', '').strip()
        if not root:
            parser.error('Specify --tracker or SOLO_OPPORTUNITIES_ROOT for an existing local tracker')
        tracker = Path(root) / TRACKER_RELATIVE_PATH
    try:
        tracker = tracker.expanduser().resolve(strict=True)
        if not tracker.is_file():
            raise ValueError('The tracker is not a file')
        rows = json.loads(args.input.read_text(encoding='utf-8'))
        if args.apply:
            count = apply_import(tracker, rows)
        else:
            _, count = render_import(tracker.read_text(encoding='utf-8'), rows)
        print(json.dumps({'new_confirmed_applications': count, 'applied': bool(args.apply and count)}))
        return 0
    except LockBusyError:
        print('Import blocked: another import holds the tracker lock', flush=True)
        return 2
    except (ValueError, KeyError, OSError, TypeError):
        print('Import blocked: invalid export or tracker structure', flush=True)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
