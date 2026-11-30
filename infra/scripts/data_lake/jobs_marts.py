#!/usr/bin/env python3
"""Jobs Silver → dbt marts → Gold, as one bounded, replayable run.

Each Silver run is a full snapshot, so the marts must be built from exactly
one Silver part. This runner builds (or re-finds) the Silver snapshot of the
current Bronze, copies that one part to a scratch directory, runs the dbt jobs
models against it in a scratch DuckDB file, and publishes every mart as an
immutable Gold Parquet part plus one Gold manifest. A rerun over the same
Bronze, models and writer versions writes nothing new.

DuckDB stays a compute layer: its file is thrown away after the run.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake.product_adapter import default_data_lake_uri  # noqa: E402
from data_lake.silver import (  # noqa: E402
    SilverProductContract,
    _canonical_json,
    _pyarrow,
    transform_bronze_to_silver,
)
from data_lake.storage import ObjectStore  # noqa: E402
from data_lake import nso_labour  # noqa: E402

DBT_PROJECT_DIR = ROOT / "infra" / "dbt"
GOLD_SCHEMA_VERSION = "1"
GOLD_SOURCE = "book-job-data"
GOLD_POINTER_PREFIX = f"control/pointers/gold/source={GOLD_SOURCE}/domain=jobs/"
# Datasets that get a common-columns Silver part beside job_postings (pointer `datasets`).
ENVELOPE_DATASETS = ("job_matches", "job_leads")
ENVELOPE_TRANSFORM_VERSION = "jobs-envelope-silver.v1"
# History datasets keep every Bronze row (docs/specs/jobs-gold-pointer.md item 8).
HISTORY_DATASETS = ("job_postings_history", "job_matches_history", "job_leads_history")
HISTORY_TRANSFORM_VERSION = "jobs-envelope-history-silver.v1"
# Mart name → columns that order its rows, so exported bytes are stable.
JOBS_MARTS: dict[str, tuple[str, ...]] = {
    "jobs_postings_daily": ("posted_date", "board"),
    "jobs_board_health": ("board",),
    "jobs_skills_demand": ("posted_week", "demand_rank", "tag"),
    "jobs_company_hiring": ("company_key",),
    "jobs_remote_access_weekly": ("posted_week", "access"),
    "jobs_skills_by_access": ("posted_week", "access_group", "tag"),
    "jobs_salary_bands": ("role_family", "level"),
    "jobs_pay_growth": ("role_family",),
    "jobs_thai_pay_growth": ("industry",),
}
DBT_SELECTOR = "+path:models/marts/jobs"


class JobsMartsError(RuntimeError):
    """Raised when dbt fails or the marts cannot be published."""


def resolve_dbt_bin() -> Path | None:
    on_path = shutil.which("dbt")
    if on_path:
        return Path(on_path)
    for candidate in (ROOT / ".venv" / "bin" / "dbt", ROOT / ".venv" / "Scripts" / "dbt.exe"):
        if candidate.exists():
            return candidate
    return None


def _model_fingerprint() -> str:
    """Hash of every file that shapes the marts, so a model change gets a new run."""
    digest = hashlib.sha256()
    paths = sorted(
        [
            *(DBT_PROJECT_DIR / "models" / "marts" / "jobs").glob("*"),
            DBT_PROJECT_DIR / "models" / "staging" / "stg_job_postings.sql",
            DBT_PROJECT_DIR / "models" / "staging" / "stg_job_postings_access.sql",
            DBT_PROJECT_DIR / "models" / "staging" / "stg_job_postings_role.sql",
            DBT_PROJECT_DIR / "models" / "staging" / "stg_nso_lfs_industry.sql",
            DBT_PROJECT_DIR / "macros" / "unique_combination.sql",
            DBT_PROJECT_DIR / "tests" / "jobs_marts_quality.sql",
        ]
    )
    for path in paths:
        digest.update(path.relative_to(DBT_PROJECT_DIR).as_posix().encode("utf-8"))
        digest.update(path.read_bytes())
    return digest.hexdigest()


# Bump when the bytes _export_mart writes change for the same inputs (utc-v1: TIMESTAMPTZ pinned to
# UTC), so Gold run ids change too and a replay never meets an older part under the same key.
EXPORT_FORMAT = "utc-v1"


def _writer_versions() -> dict[str, str]:
    import duckdb  # type: ignore

    pa, _ = _pyarrow()
    return {"duckdb": duckdb.__version__, "pyarrow": pa.__version__, "export": EXPORT_FORMAT}


def _run_dbt(
    silver_part: Path | None,
    workdir: Path,
    *,
    selector: str = DBT_SELECTOR,
    silver_var: str = "jobs_silver_part",
    extra_vars: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Build `selector` against one Silver part and/or extra vars (shared with news/sales runners)."""
    dbt = resolve_dbt_bin()
    if dbt is None:
        raise JobsMartsError("dbt not found (install the data-lake extras: uv sync --all-extras)")
    target = workdir / "target"
    target.mkdir()
    env = {**os.environ, "DBT_DUCKDB_PATH": str(workdir / "marts.duckdb")}
    result = subprocess.run(
        [
            str(dbt),
            "build",
            "--select",
            selector,
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--target-path",
            str(target),
            "--log-path",
            str(workdir / "logs"),
            "--vars",
            json.dumps({**({silver_var: str(silver_part)} if silver_part else {}), **(extra_vars or {})}),
        ],
        cwd=str(DBT_PROJECT_DIR),
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        tail = (result.stdout[-3000:] + result.stderr[-1000:]).strip()
        raise JobsMartsError(f"dbt build failed:\n{tail}")
    run_results = json.loads((target / "run_results.json").read_text(encoding="utf-8"))
    statuses: dict[str, int] = {}
    for item in run_results.get("results", []):
        statuses[item["status"]] = statuses.get(item["status"], 0) + 1
    return {"database": workdir / "marts.duckdb", "statuses": statuses}


def _export_mart(database: Path, mart: str, order_by: tuple[str, ...], destination: Path) -> int:
    import duckdb  # type: ignore

    _, pq = _pyarrow()
    con = duckdb.connect(str(database), read_only=True)
    try:
        # TIMESTAMPTZ columns take the session timezone into the Arrow schema; pin UTC so the same
        # gold_run_id exports the same bytes on any host (the dbt profile's setting does not carry over).
        con.execute("set TimeZone = 'UTC'")
        table = con.sql(f"select * from {mart} order by {', '.join(order_by)}").to_arrow_table()
    finally:
        con.close()
    pq.write_table(table, destination, compression="zstd", version="2.6")
    return table.num_rows


def _freshness(database: Path, now: datetime, stale_hours: float) -> dict[str, Any]:
    import duckdb  # type: ignore

    con = duckdb.connect(str(database), read_only=True)
    try:
        newest = con.sql("select max(last_seen_at) from jobs_board_health").fetchall()[0][0]
    finally:
        con.close()
    if newest is None:
        return {"max_seen_at": None, "age_hours": None, "stale": True, "stale_hours": stale_hours}
    if newest.tzinfo is None:
        newest = newest.replace(tzinfo=timezone.utc)
    age = (now - newest).total_seconds() / 3600
    return {
        "max_seen_at": newest.isoformat(),
        "age_hours": round(age, 2),
        "stale": age > stale_hours,
        "stale_hours": stale_hours,
    }


def run_jobs_marts(
    *,
    data_lake_uri: str = "",
    max_invalid_ratio: float = 0.02,
    stale_hours: float = 24.0,
    now: datetime | None = None,
    nso_fetch: nso_labour.Fetch | None = None,
) -> dict[str, Any]:
    """Build Silver for the current Bronze, then the jobs marts, then Gold.

    ``nso_fetch`` reads one NSO table; None (the default) uses only NSO copies already in Bronze. See
    nso_labour.resolve.
    """
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    uri = default_data_lake_uri(data_lake_uri=data_lake_uri)
    silver = transform_bronze_to_silver(
        SilverProductContract(max_invalid_ratio=max_invalid_ratio),
        data_lake_uri=uri,
    )
    store = ObjectStore(uri)

    with tempfile.TemporaryDirectory(prefix="solo-empire-jobs-marts-") as temp_dir:
        workdir = Path(temp_dir)
        nso = nso_labour.resolve(store, nso_fetch, workdir, now)
        nso_input = {
            name: {k: entry[k] for k in ("table", "status", "error", "bronze_key", "sha256") if k in entry}
            for name, entry in nso.items()
        }
        gold_run_id = "gold-" + hashlib.sha256(
            _canonical_json(
                {
                    "silver_run_id": silver["silver_run_id"],
                    "models": _model_fingerprint(),
                    "writers": _writer_versions(),
                    "nso_lfs": {
                        "normalise": nso_labour.NORMALISE_VERSION,
                        **{name: entry.get("sha256") for name, entry in nso.items()},
                    },
                }
            ).encode("utf-8")
        ).hexdigest()[:24]
        silver_part = workdir / "silver.parquet"
        silver_part.write_bytes(store.get_bytes(silver["silver_key"]))
        dbt_result = _run_dbt(
            silver_part,
            workdir,
            extra_vars={
                "nso_employment_csv": str(nso["employment"]["path"]),
                "nso_wages_csv": str(nso["wages"]["path"]),
            },
        )
        database = dbt_result["database"]
        freshness = _freshness(database, now, stale_hours)

        marts: dict[str, dict[str, Any]] = {}
        for mart, order_by in JOBS_MARTS.items():
            local = workdir / f"{mart}.parquet"
            rows = _export_mart(database, mart, order_by, local)
            key = (
                f"gold/domain=jobs/dataset={mart}/schema_version={GOLD_SCHEMA_VERSION}/"
                f"part-{gold_run_id}.parquet"
            )
            put = store.put_bytes(key, local.read_bytes(), content_type="application/vnd.apache.parquet")
            marts[mart] = {"key": put.key, "sha256": put.sha256, "rows": rows, "existed": put.existed}

    manifest = {
        "manifest_version": "1",
        "layer": "gold",
        "source": GOLD_SOURCE,
        "domain": "jobs",
        "schema_version": GOLD_SCHEMA_VERSION,
        "gold_run_id": gold_run_id,
        "input": {
            "layer": "silver",
            "silver_run_id": silver["silver_run_id"],
            "silver_key": silver["silver_key"],
            "record_count": silver["record_count"],
            # "key" so the lake audit (maintenance.py) counts the Bronze CSV as referenced.
            "nso_lfs": {
                name: {
                    "table": entry["table"],
                    **({"key": entry["bronze_key"], "sha256": entry["sha256"]} if "bronze_key" in entry else {}),
                }
                for name, entry in nso_input.items()
            },
        },
        "marts": [
            {"dataset": name, "key": mart["key"], "sha256": mart["sha256"], "rows": mart["rows"]}
            for name, mart in marts.items()
        ],
        "dbt": {"selector": DBT_SELECTOR, "statuses": dbt_result["statuses"]},
        "privacy_class": "internal",
    }
    manifest_key = (
        f"control/manifests/gold/source={GOLD_SOURCE}/domain=jobs/"
        f"gold_run_id={gold_run_id}.json"
    )
    manifest_put = store.put_bytes(
        manifest_key,
        (_canonical_json(manifest) + "\n").encode("utf-8"),
        content_type="application/json",
    )
    datasets = {
        "job_postings": {
            "silver_key": silver["silver_key"],
            "silver_run_id": silver["silver_run_id"],
            "record_count": silver["record_count"],
        }
    }
    envelope_silver: dict[str, dict[str, Any]] = {}
    for name in ENVELOPE_DATASETS + HISTORY_DATASETS:
        history = name in HISTORY_DATASETS
        # Best-effort: the API reads these, the marts do not, so a failure here
        # falls back to Bronze in the API instead of blocking Gold.
        try:
            built = transform_bronze_to_silver(
                SilverProductContract(
                    bronze_dataset=name,
                    silver_dataset=name,
                    normalizer="jobs_envelope",
                    transform_version=HISTORY_TRANSFORM_VERSION if history else ENVELOPE_TRANSFORM_VERSION,
                    required_fields=("source_record_id",),
                    max_invalid_ratio=max_invalid_ratio,
                    keep_all_versions=history,
                ),
                data_lake_uri=uri,
            )
        except Exception as exc:  # noqa: BLE001 - reported, never fatal
            envelope_silver[name] = {"error": f"{type(exc).__name__}: {exc}"}
            continue
        datasets[name] = {
            "silver_key": built["silver_key"],
            "silver_run_id": built["silver_run_id"],
            "record_count": built["record_count"],
        }
        envelope_silver[name] = dict(datasets[name])
    # The store is write-once, so readers find the newest run through a key that
    # sorts by publish time (docs/specs/jobs-gold-pointer.md).
    pointer = {
        "datasets": datasets,
        "pointer_version": "1",
        "layer": "gold",
        "source": GOLD_SOURCE,
        "domain": "jobs",
        "published_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "gold_run_id": gold_run_id,
        "manifest_key": manifest_put.key,
        "silver_run_id": silver["silver_run_id"],
        "silver_key": silver["silver_key"],
        "silver_record_count": silver["record_count"],
    }
    body = (_canonical_json(pointer) + "\n").encode("utf-8")
    # The digest keeps a same-second retry whose envelope results changed from
    # colliding with the earlier, write-once pointer; identical retries stay no-ops.
    pointer_put = store.put_bytes(
        f"{GOLD_POINTER_PREFIX}published_at={now.strftime('%Y%m%dT%H%M%SZ')}-{gold_run_id}-"
        f"{hashlib.sha256(body).hexdigest()[:12]}.json",
        body,
        content_type="application/json",
    )
    quality = silver["quality"]
    return {
        "status": "stale" if freshness["stale"] else "success",
        "layer": "gold",
        "data_lake": store.describe(),
        "silver_run_id": silver["silver_run_id"],
        "gold_run_id": gold_run_id,
        "silver": {
            "key": silver["silver_key"],
            "existed": silver["silver_existed"],
            "record_count": silver["record_count"],
            "invalid_count": quality.get("invalid_count", 0),
            "excluded_count": quality.get("excluded_count", 0),
            "rejects_key": silver["rejects_key"],
        },
        "marts": marts,
        "manifest_key": manifest_put.key,
        "manifest_existed": manifest_put.existed,
        "pointer_key": pointer_put.key,
        "pointer_existed": pointer_put.existed,
        "envelope_silver": envelope_silver,
        "dbt": manifest["dbt"],
        "freshness": freshness,
        "nso_lfs": nso_input,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    parser.add_argument("--max-invalid-ratio", type=float, default=0.02)
    parser.add_argument("--stale-hours", type=float, default=24.0)
    parser.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    try:
        result = run_jobs_marts(
            data_lake_uri=args.data_lake_uri,
            max_invalid_ratio=args.max_invalid_ratio,
            stale_hours=args.stale_hours,
            nso_fetch=nso_labour.entrypoint_fetch(),
        )
    except Exception as exc:  # noqa: BLE001 - concise fail-closed CLI boundary
        payload = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
        if args.as_json:
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        else:
            print(f"Jobs marts: FAILED — {payload['error']}", file=sys.stderr)
        return 2
    if args.as_json:
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    else:
        print(f"Jobs marts: {result['status'].upper()}")
        print(f"  Silver: {result['silver']['record_count']} rows ({result['silver_run_id']})")
        for name, mart in result["marts"].items():
            print(f"  {name}: {mart['rows']} rows → {mart['key']}")
        for name, built in result["envelope_silver"].items():
            print(f"  {name} Silver: {built.get('record_count', built.get('error'))}")
        for name, entry in result["nso_lfs"].items():
            print(f"  NSO {name}: {entry['status']}{' — ' + entry['error'] if entry.get('error') else ''}")
        print(f"  manifest: {result['manifest_key']}")
        print(f"  freshness: {result['freshness']}")
    # Stale data is still published (it is correct for its input), but the
    # exit code lets the scheduler's heartbeat report it.
    return 3 if result["status"] == "stale" else 0


if __name__ == "__main__":
    raise SystemExit(main())
