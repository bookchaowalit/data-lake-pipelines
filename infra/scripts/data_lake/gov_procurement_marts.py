#!/usr/bin/env python3
"""e-GP Bronze → Silver → dbt marts → Gold, as one bounded, replayable run.

Same shape as news_marts.py (docs/specs/gov-procurement.md, Silver and Gold): build (or re-find)
the Silver snapshot of the current e-GP Bronze (one row per project, latest version), compute each
project's first-seen instant over every committed Bronze batch, run the dbt gov_procurement models
in a scratch DuckDB file, and publish every mart as an immutable Gold Parquet part, one Gold
manifest and one publish pointer. A rerun over the same inputs, models and writers writes nothing.
Output prints counts and object keys only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tempfile
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake.gov_procurement import DATASET, DOMAIN, SOURCE  # noqa: E402
from data_lake.jobs_marts import _export_mart, _run_dbt, _writer_versions  # noqa: E402
from data_lake.product_adapter import default_data_lake_uri  # noqa: E402
from data_lake.silver import (
    SilverProductContract,
    _canonical_json,
    transform_bronze_to_silver,
)  # noqa: E402
from data_lake.storage import ObjectStore, StorageConflict  # noqa: E402

DBT_PROJECT_DIR = ROOT / "infra" / "dbt"
GOLD_SCHEMA_VERSION = "1"
GOLD_MANIFEST_PREFIX = f"control/manifests/gold/source={SOURCE}/domain={DOMAIN}/"
GOLD_POINTER_PREFIX = f"control/pointers/gold/source={SOURCE}/domain={DOMAIN}/"
TRANSFORM_VERSION = "egp-contracts-silver.v1"
# Mart name → columns that order its rows, so exported bytes are stable.
EGP_MARTS: dict[str, tuple[str, ...]] = {
    "egp_contracts": ("id",),
    "egp_contract_winners": ("project_id", "contract_no", "winner_name"),
    "egp_awards_by_agency_month": ("month", "dept_name"),
    "egp_top_winners": ("fiscal_year", "winner_name"),
}
DBT_SELECTOR = "+path:models/marts/gov_procurement"


def egp_silver_contract(max_invalid_ratio: float = 0.02) -> SilverProductContract:
    """Silver contract for e-GP contracts (docs/specs/gov-procurement.md, Silver and Gold item 1)."""
    return SilverProductContract(
        source=SOURCE,
        domain=DOMAIN,
        bronze_dataset=DATASET,
        silver_dataset=DATASET,
        product_schema_version="egp.silver.v1",
        bronze_product_schema_version="egp.v1",
        transform_version=TRANSFORM_VERSION,
        normalizer="egp_contracts",
        required_fields=("source_record_id",),
        privacy_class="public",
        max_invalid_ratio=max_invalid_ratio,
        # event_time is the transaction date, which a correction can move back: newest arrival wins.
        latest_by_received_at=True,
    )


def _model_fingerprint() -> str:
    """Hash of every file that shapes the marts, so a model change gets a new run."""
    digest = hashlib.sha256()
    paths = sorted(
        [
            *(DBT_PROJECT_DIR / "models" / "marts" / "gov_procurement").glob("*"),
            DBT_PROJECT_DIR / "models" / "staging" / "stg_egp_contracts.sql",
            DBT_PROJECT_DIR / "macros" / "unique_combination.sql",
            DBT_PROJECT_DIR / "tests" / "egp_marts_quality.sql",
            DBT_PROJECT_DIR / "dbt_project.yml",
        ]
    )
    for path in paths:
        digest.update(path.relative_to(DBT_PROJECT_DIR).as_posix().encode("utf-8"))
        digest.update(path.read_bytes())
    return digest.hexdigest()


def _parse_instant(value: str) -> datetime:
    parsed = datetime.fromisoformat(
        value.strip().replace(" ", "T").replace("Z", "+00:00")
    )
    return (
        parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    ).astimezone(timezone.utc)


def committed_parts(data_lake_uri: str) -> list[str]:
    """Bronze parts of egp_contracts named by a commit manifest (ADR-0001)."""
    store = ObjectStore(data_lake_uri)
    parts = []
    for key, body in sorted(store.get_prefix(f"control/manifests/source={SOURCE}/").items()):
        if "/batch_id=" not in key or not key.endswith(".json"):
            continue
        try:
            manifest = json.loads(body)
        except ValueError:
            continue
        if manifest.get("domain") != DOMAIN or manifest.get("dataset") != DATASET:
            continue
        bronze_key = (manifest.get("bronze") or {}).get("key")
        if bronze_key:
            uri = store.object_uri(bronze_key)
            parts.append(urllib.parse.unquote(uri[len("file://"):]) if uri.startswith("file://") else uri)
    return parts


def first_seen(data_lake_uri: str) -> list[tuple[str, datetime]]:
    """(project id, earliest Bronze received_at) over every committed batch, sorted by id."""
    from data_lake.query import query_parquet

    parts = committed_parts(data_lake_uri)
    if not parts:
        return []
    rows = query_parquet(
        parts,
        "SELECT source_record_id AS id, CAST(received_at AS VARCHAR) AS at FROM lake_table "
        "WHERE source_record_id IS NOT NULL",
    )
    earliest: dict[str, datetime] = {}
    for row in rows:
        at = _parse_instant(str(row["at"]))
        rid = str(row["id"])
        if rid not in earliest or at < earliest[rid]:
            earliest[rid] = at
    return sorted(earliest.items())


def _write_first_seen(pairs: list[tuple[str, datetime]], destination: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "id": pa.array([p[0] for p in pairs], type=pa.string()),
            "first_seen_at": pa.array(
                [p[1] for p in pairs], type=pa.timestamp("us", tz="UTC")
            ),
        }
    )
    pq.write_table(table, destination, compression="zstd", version="2.6")


def run_egp_marts(
    *,
    data_lake_uri: str = "",
    max_invalid_ratio: float = 0.02,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Build Silver for the current e-GP Bronze, then the marts, then Gold."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    uri = default_data_lake_uri(data_lake_uri=data_lake_uri)
    silver = transform_bronze_to_silver(
        egp_silver_contract(max_invalid_ratio), data_lake_uri=uri
    )
    seen = first_seen(uri)
    seen_hash = hashlib.sha256(
        _canonical_json([[rid, at.isoformat()] for rid, at in seen]).encode("utf-8")
    ).hexdigest()
    store = ObjectStore(uri)
    gold_run_id = (
        "gold-"
        + hashlib.sha256(
            _canonical_json(
                {
                    "silver_run_id": silver["silver_run_id"],
                    "first_seen": seen_hash,
                    "models": _model_fingerprint(),
                    "writers": _writer_versions(),
                }
            ).encode("utf-8")
        ).hexdigest()[:24]
    )

    with tempfile.TemporaryDirectory(prefix="solo-empire-egp-marts-") as temp_dir:
        workdir = Path(temp_dir)
        silver_part = workdir / "silver.parquet"
        silver_part.write_bytes(store.get_bytes(silver["silver_key"]))
        seen_part = workdir / "first_seen.parquet"
        _write_first_seen(seen, seen_part)
        dbt_result = _run_dbt(
            silver_part,
            workdir,
            selector=DBT_SELECTOR,
            silver_var="egp_silver_part",
            extra_vars={"egp_first_seen_part": str(seen_part)},
        )
        database = dbt_result["database"]
        marts: dict[str, dict[str, Any]] = {}
        for mart, order_by in EGP_MARTS.items():
            local = workdir / f"{mart}.parquet"
            rows = _export_mart(database, mart, order_by, local)
            key = (
                f"gold/domain={DOMAIN}/dataset={mart}/schema_version={GOLD_SCHEMA_VERSION}/"
                f"part-{gold_run_id}.parquet"
            )
            put = store.put_bytes(
                key, local.read_bytes(), content_type="application/vnd.apache.parquet"
            )
            marts[mart] = {
                "key": put.key,
                "sha256": put.sha256,
                "rows": rows,
                "existed": put.existed,
            }

    manifest = {
        "manifest_version": "1",
        "layer": "gold",
        "source": SOURCE,
        "domain": DOMAIN,
        "schema_version": GOLD_SCHEMA_VERSION,
        "gold_run_id": gold_run_id,
        "input": {
            "layer": "silver",
            "silver_run_id": silver["silver_run_id"],
            "silver_key": silver["silver_key"],
            "record_count": silver["record_count"],
            "first_seen_sha256": seen_hash,
            "first_seen_count": len(seen),
        },
        "marts": [
            {
                "dataset": name,
                "key": mart["key"],
                "sha256": mart["sha256"],
                "rows": mart["rows"],
            }
            for name, mart in marts.items()
        ],
        "dbt": {"selector": DBT_SELECTOR, "statuses": dbt_result["statuses"]},
        "privacy_class": "public",
    }
    manifest_put = store.put_bytes(
        f"{GOLD_MANIFEST_PREFIX}gold_run_id={gold_run_id}.json",
        (_canonical_json(manifest) + "\n").encode("utf-8"),
        content_type="application/json",
    )
    pointer = {
        "pointer_version": "1",
        "layer": "gold",
        "source": SOURCE,
        "domain": DOMAIN,
        "published_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "gold_run_id": gold_run_id,
        "manifest_key": manifest_put.key,
        "silver_run_id": silver["silver_run_id"],
        "silver_key": silver["silver_key"],
        "silver_record_count": silver["record_count"],
    }
    # A replay of unchanged inputs reuses the newest pointer when it already names this run.
    existing = store.list_keys(GOLD_POINTER_PREFIX)
    newest = max(existing) if existing else ""
    if newest and f"-{gold_run_id}-" in newest.rsplit("/", 1)[-1]:
        pointer_key, pointer_existed = newest, True
    else:
        body = (_canonical_json(pointer) + "\n").encode("utf-8")
        pointer_put = store.put_bytes(
            f"{GOLD_POINTER_PREFIX}published_at={now.strftime('%Y%m%dT%H%M%SZ')}-{gold_run_id}-"
            f"{hashlib.sha256(body).hexdigest()[:12]}.json",
            body,
            content_type="application/json",
        )
        pointer_key, pointer_existed = pointer_put.key, pointer_put.existed
    quality = silver["quality"]
    return {
        "status": "success",
        "layer": "gold",
        "silver_run_id": silver["silver_run_id"],
        "gold_run_id": gold_run_id,
        "silver": {
            "key": silver["silver_key"],
            "existed": silver["silver_existed"],
            "record_count": silver["record_count"],
            "invalid_count": quality.get("invalid_count", 0),
            "rejects_key": silver["rejects_key"],
        },
        "first_seen": len(seen),
        "marts": marts,
        "manifest_key": manifest_put.key,
        "manifest_existed": manifest_put.existed,
        "pointer_key": pointer_key,
        "pointer_existed": pointer_existed,
        "dbt": manifest["dbt"],
    }


def read_gold_contracts(data_lake_uri: str) -> list[dict[str, Any]]:
    """Rows of egp_contracts from the newest Gold pointer ([] when nothing is published yet)."""
    from data_lake.query import query_parquet

    store = ObjectStore(default_data_lake_uri(data_lake_uri=data_lake_uri))
    pointers = store.list_keys(GOLD_POINTER_PREFIX)
    if not pointers:
        return []
    pointer = json.loads(store.get_bytes(max(pointers)))
    manifest = json.loads(store.get_bytes(pointer["manifest_key"]))
    key = next(m["key"] for m in manifest["marts"] if m["dataset"] == "egp_contracts")
    uri = store.object_uri(key)
    path = urllib.parse.unquote(uri[len("file://"):]) if uri.startswith("file://") else uri
    return query_parquet(path, "SELECT * FROM lake_table")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", "")
    )
    parser.add_argument("--max-invalid-ratio", type=float, default=0.02)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = run_egp_marts(
            data_lake_uri=args.data_lake_uri, max_invalid_ratio=args.max_invalid_ratio
        )
    except Exception as exc:  # noqa: BLE001 — the exception type only (logs may be shared)
        failure = {"status": "failed", "error": type(exc).__name__}
        if isinstance(exc, StorageConflict):
            failure["detail"] = str(exc)  # names the object key, nothing else
        print(json.dumps(failure))
        return 2
    print(
        json.dumps(
            {
                "status": result["status"],
                "gold_run_id": result["gold_run_id"],
                "silver_records": result["silver"]["record_count"],
                "silver_invalid": result["silver"]["invalid_count"],
                "first_seen": result["first_seen"],
                "marts": {
                    name: {"rows": m["rows"], "existed": m["existed"]}
                    for name, m in result["marts"].items()
                },
                "manifest_existed": result["manifest_existed"],
                "dbt": result["dbt"]["statuses"],
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
