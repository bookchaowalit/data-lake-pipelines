#!/usr/bin/env python3
"""Land the daily cloud cost check results in Bronze (spec: docs/specs/cloud-costs.md).

The cost check (platform-cloud-api ``adapters/cloud_cost_check.py``, WSL timer 08:30) keeps one JSON
result per day in ``~/.local/state/cloud-cost-check/<date>.json``. This reads the latest days and
lands two datasets under ``domain=finops``, ``source=cloud-cost-check``:

* ``cloud_cost_daily``: one row per day and provider (Railway, Cloudflare, Vercel, Neon).
* ``railway_project_cost_daily``: one row per day and Railway project.

The files hold no secret (the check never writes one), only amounts, plans and project names.
Batches are content-addressed, so a re-run over the same days writes nothing.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.ingest import ingest_records  # noqa: E402

SOURCE = "cloud-cost-check"
DOMAIN = "finops"
DEFAULT_STATE_DIR = Path.home() / ".local" / "state" / "cloud-cost-check"
DEFAULT_LAKE_URI = str(ROOT / "data" / "lake")
DEFAULT_DAYS = 3
SCHEMA = "solo-empire.cloud-cost-check.v1"
# Provider fields kept in cloud_cost_daily (missing ones are null).
PROVIDER_FIELDS = (
    "plan",
    "spent_usd",
    "projected_usd",
    "budget_usd",
    "usage_limit_usd",
    "computed_usd",
    "other_projects_usd",
    "r2_estimate_usd",
    "charged",
)


class StateError(RuntimeError):
    """A result file is missing, unreadable or not a cost check result."""


def read_results(state_dir: Path, days: int, today: datetime) -> list[dict[str, Any]]:
    """The result files of the last ``days`` days (by file name), oldest first."""
    first = (today - timedelta(days=days - 1)).date().isoformat()
    results = []
    for path in sorted(state_dir.glob("????-??-??.json")):
        if path.stem < first:
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise StateError(f"{path.name}: {type(exc).__name__}") from None
        if data.get("schema_version") != SCHEMA:
            raise StateError(f"{path.name}: schema {data.get('schema_version')!r}")
        results.append(data)
    return results


def provider_rows(result: dict[str, Any]) -> list[dict[str, Any]]:
    day = result["checked_at"][:10]
    rows = []
    for p in result.get("providers", []):
        row: dict[str, Any] = {
            "id": f"{day}:{p['provider']}",
            "date": day,
            "checked_at": result["checked_at"],
            "provider": p["provider"],
            "problems": len(p.get("problems") or []),
            "lookup_failed": "error" in p,
        }
        for field in PROVIDER_FIELDS:
            row[field] = p.get(field)
        rows.append(row)
    return rows


def railway_project_rows(result: dict[str, Any]) -> list[dict[str, Any]]:
    day = result["checked_at"][:10]
    railway: dict[str, Any] = next(
        (p for p in result.get("providers", []) if p.get("provider") == "railway"), {}
    )
    return [
        {
            "id": f"{day}:{proj['project']}",
            "date": day,
            "checked_at": result["checked_at"],
            "project": proj["project"],
            "spent_usd": proj.get("spent_usd"),
            "projected_usd": proj.get("projected_usd"),
            "period_end": railway.get("period_end"),
        }
        for proj in railway.get("projects") or []
    ]


def capture(
    state_dir: Path,
    data_lake_uri: str,
    *,
    days: int = DEFAULT_DAYS,
    today: datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    results = read_results(state_dir, days, today or datetime.now(UTC))
    records = {
        "cloud_cost_daily": [r for res in results for r in provider_rows(res)],
        "railway_project_cost_daily": [
            r for res in results for r in railway_project_rows(res)
        ],
    }
    if dry_run:
        return {
            "status": "dry-run",
            "days": len(results),
            "datasets": {k: {"records": len(v)} for k, v in records.items()},
        }
    out: dict[str, Any] = {}
    for dataset, rows in records.items():
        if not rows:
            out[dataset] = {"records": 0, "new": False, "manifest_key": None}
            continue
        result = ingest_records(
            rows,
            source=SOURCE,
            domain=DOMAIN,
            dataset=dataset,
            data_lake_uri=data_lake_uri,
            source_record_id_field="id",
            event_time_field="checked_at",
            # Constant metadata keeps the batch id a pure content hash (re-runs write nothing).
            metadata={"provider": SOURCE},
            privacy_class="private",
            retention_class="operational",
        )
        out[dataset] = {
            "records": len(rows),
            "new": not result["manifest_existed"],
            "manifest_key": result["manifest_key"],
        }
    return {"status": "captured", "days": len(results), "datasets": out}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument(
        "--days",
        type=int,
        default=DEFAULT_DAYS,
        help="how many recent days to land (default 3; more for a backfill)",
    )
    parser.add_argument(
        "--data-lake-uri",
        default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", DEFAULT_LAKE_URI),
    )
    parser.add_argument(
        "--require-cloud",
        action="store_true",
        help="fail unless the lake URI is s3:// (scheduled runs must never fall back to a local path)",
    )
    parser.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    uri = (args.data_lake_uri or "").strip()
    if not uri or (args.require_cloud and not uri.startswith("s3://")):
        print(json.dumps({"status": "error", "error": "LakeUriNotConfigured"}))
        return 2
    if args.days < 1:
        print(json.dumps({"status": "error", "error": "BadDays"}))
        return 2
    try:
        report = capture(args.state_dir, uri, days=args.days, dry_run=args.dry_run)
    except Exception as exc:  # noqa: BLE001 — the exception type only
        print(json.dumps({"status": "error", "error": type(exc).__name__}))
        return 2
    if report["days"] == 0:
        # No result in the window: the cost check itself did not run.
        print(json.dumps({**report, "status": "error", "error": "NoResults"}))
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
