#!/usr/bin/env python3
"""Property Bronze (property-gov) → dbt marts → Gold, as one bounded, replayable run.

Spec: docs/specs/property-marts.md. Reads the newest good Bronze copy of each property-gov dataset (the check
objects property_gov.py writes), normalises each to a small UTF-8 CSV, builds the dbt models under
models/marts/property in a scratch DuckDB file, and publishes every mart as an immutable Gold Parquet part with
one Gold manifest and one publish pointer. A rerun over the same Bronze copies, models and writers writes nothing
new. Output prints counts and object keys only.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from collections.abc import Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake import property_gov  # noqa: E402
from data_lake.jobs_marts import _export_mart, _run_dbt, _writer_versions  # noqa: E402
from data_lake.silver import _canonical_json  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

DOMAIN = "property"
SOURCE = property_gov.SOURCE
DBT_PROJECT_DIR = ROOT / "infra" / "dbt"
DBT_SELECTOR = "+path:models/marts/property"
GOLD_SCHEMA_VERSION = "1"
GOLD_MANIFEST_PREFIX = f"control/manifests/gold/source={SOURCE}/domain={DOMAIN}/"
GOLD_POINTER_PREFIX = f"control/pointers/gold/source={SOURCE}/domain={DOMAIN}/"
# Bump when a normaliser changes the CSV bytes dbt reads for the same Bronze file.
NORMALISE_VERSION = "property-csv.v1"
# Meaning of the mart columns. Bump on any change a reader must know about; readers (property_bi_site.py) refuse
# an older Gold. v2: Treasury "NULL" read as missing, buildings NULL (not 0) when no row names one.
MARTS_VERSION = "property-marts.v2"
# Mart name → columns that order its rows, so exported bytes are stable.
PROPERTY_MARTS: dict[str, tuple[str, ...]] = {
    "property_condo_projects": ("condo_id",),
    "property_condo_by_district": ("province", "district"),
    "property_building_cost": ("province_code", "building_type_id"),
    "property_house_transfers": ("year_be", "province", "house_type"),
}


class PropertyMartsError(RuntimeError):
    """A Bronze copy is missing or does not normalise."""


def _write_csv(header: tuple[str, ...], rows: list[list[str]]) -> bytes:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return out.getvalue().encode("utf-8")


def _csv_rows(raw: bytes, encoding: str, columns: tuple[str, ...]) -> list[list[str]]:
    text = raw.decode(encoding).lstrip("﻿")
    reader = csv.DictReader(io.StringIO(text), strict=True)
    reader.fieldnames = [name.strip() for name in (reader.fieldnames or [])]
    missing = [c for c in columns if c not in reader.fieldnames]
    if missing:
        raise PropertyMartsError(f"missing columns: {', '.join(missing)}")
    return [[(row.get(c) or "").strip() for c in columns] for row in reader]


def normalise_condo(raw: bytes) -> bytes:
    columns = ("CONDO_ID", "CONDO_NAME", "BUILD_NAME", "CHANGWAT_NAME", "AMPHUR_NAME", "TUMBON_NAME",
               "OFLEVEL", "USE_CATG", "VAL_AMT_P_MET")
    rows = _csv_rows(raw, property_gov.DATASETS["treasury-condo-valuation"].encoding, columns)
    return _write_csv(("condo_id", "condo_name", "building", "province", "district", "subdistrict", "floor_label",
                       "use_category", "price_per_sqm"), rows)


def normalise_building(raw: bytes) -> bytes:
    columns = ("ID_CONSTR", "NAME_CONSTR", "CHANGWAT_CODE", "CHANGWAT_NAME", "PRICE_CONSTR")
    rows = _csv_rows(raw, property_gov.DATASETS["treasury-building-valuation"].encoding, columns)
    return _write_csv(("building_type_id", "building_type", "province_code", "province", "price_per_sqm"), rows)


def normalise_transfer(raw: bytes) -> bytes:
    try:
        items = json.loads(raw.decode("utf-8"))["result"]["items"]
    except (ValueError, KeyError, TypeError):
        raise PropertyMartsError("transfer answer not understood") from None
    keys = ("year", "province_name", "dataset_type", "house_type", "unit")
    # A JSON 0 stays "0"; only an absent value becomes blank (and "-" stays "-", read as missing by staging).
    rows = [["" if item.get(k) is None else str(item.get(k)).strip() for k in keys] for item in items
            if isinstance(item, dict) and str(item.get("year") or "").strip()]
    return _write_csv(("year", "province", "dataset_type", "house_type", "units"), rows)


# dbt var → (property-gov dataset, normaliser)
INPUTS: dict[str, tuple[str, Callable[[bytes], bytes]]] = {
    "prop_condo_csv": ("treasury-condo-valuation", normalise_condo),
    "prop_building_csv": ("treasury-building-valuation", normalise_building),
    "prop_transfer_csv": ("nhic-house-transfer", normalise_transfer),
}


def _model_fingerprint() -> str:
    """Hash of every file that shapes the marts, so a model change gets a new run."""
    digest = hashlib.sha256()
    paths = sorted([
        *(DBT_PROJECT_DIR / "models" / "marts" / "property").glob("*"),
        *(DBT_PROJECT_DIR / "models" / "staging").glob("stg_property_*.sql"),
        DBT_PROJECT_DIR / "macros" / "unique_combination.sql",
        DBT_PROJECT_DIR / "tests" / "property_marts_quality.sql",
        DBT_PROJECT_DIR / "dbt_project.yml",
    ])
    for path in paths:
        digest.update(path.relative_to(DBT_PROJECT_DIR).as_posix().encode("utf-8"))
        digest.update(path.read_bytes())
    return digest.hexdigest()


def current_inputs(store: ObjectStore) -> dict[str, dict[str, Any]]:
    """The newest good Bronze copy of each dataset; raises when one has never landed."""
    found: dict[str, dict[str, Any]] = {}
    for var, (dataset, _) in INPUTS.items():
        check = property_gov._latest_check(store, dataset)
        if not check:
            raise PropertyMartsError(f"no Bronze copy of {dataset} yet")
        found[var] = {"dataset": dataset, "bronze_key": check["bronze_key"], "sha256": check["sha256"],
                      "rows": check["rows"], "licence": check.get("licence"),
                      # the catalog's last_modified of the source file, shown on the site as the data date
                      "resource_modified": check.get("resource_modified") or None}
    return found


def run_property_marts(store: ObjectStore, *, now: datetime | None = None) -> dict[str, Any]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    inputs = current_inputs(store)
    gold_run_id = "gold-" + hashlib.sha256(_canonical_json({
        "inputs": {var: entry["sha256"] for var, entry in inputs.items()},
        "normalise": NORMALISE_VERSION,
        "marts_version": MARTS_VERSION,
        "models": _model_fingerprint(),
        "writers": _writer_versions(),
    }).encode("utf-8")).hexdigest()[:24]

    marts: dict[str, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory(prefix="solo-empire-property-marts-") as temp_dir:
        workdir = Path(temp_dir)
        extra_vars: dict[str, str] = {}
        for var, (dataset, normalise) in INPUTS.items():
            raw = store.get_bytes(inputs[var]["bronze_key"])
            if hashlib.sha256(raw).hexdigest() != inputs[var]["sha256"]:
                raise PropertyMartsError(f"Bronze copy of {dataset} does not match its check")
            local = workdir / f"{var}.csv"
            local.write_bytes(normalise(raw))
            extra_vars[var] = str(local)
        dbt_result = _run_dbt(None, workdir, selector=DBT_SELECTOR, extra_vars=extra_vars)
        database = dbt_result["database"]
        for mart, order_by in PROPERTY_MARTS.items():
            local = workdir / f"{mart}.parquet"
            rows = _export_mart(database, mart, order_by, local)
            put = store.put_bytes(
                f"gold/domain={DOMAIN}/dataset={mart}/schema_version={GOLD_SCHEMA_VERSION}/part-{gold_run_id}.parquet",
                local.read_bytes(), content_type="application/vnd.apache.parquet",
            )
            marts[mart] = {"key": put.key, "sha256": put.sha256, "rows": rows, "existed": put.existed}

    manifest = {
        "manifest_version": "1",
        "layer": "gold",
        "source": SOURCE,
        "domain": DOMAIN,
        "schema_version": GOLD_SCHEMA_VERSION,
        "gold_run_id": gold_run_id,
        # "key" names each Bronze file, the field the lake audit (maintenance.py) follows for lineage.
        "marts_version": MARTS_VERSION,
        "input": {"layer": "bronze", "datasets": {e["dataset"]: {"key": e["bronze_key"], "sha256": e["sha256"],
                                                                 "rows": e["rows"], "licence": e["licence"],
                                                                 "resource_modified": e["resource_modified"]}
                                                  for e in inputs.values()},
                  "normalise": NORMALISE_VERSION},
        "marts": [{"dataset": name, "key": m["key"], "sha256": m["sha256"], "rows": m["rows"]}
                  for name, m in marts.items()],
        "dbt": {"selector": DBT_SELECTOR, "statuses": dbt_result["statuses"]},
        "licence": "Open Data Common (attribution: กรมธนารักษ์, ศูนย์ข้อมูลที่อยู่อาศัยแห่งชาติ)",
        "privacy_class": "public",
    }
    manifest_put = store.put_bytes(f"{GOLD_MANIFEST_PREFIX}gold_run_id={gold_run_id}.json",
                                   (_canonical_json(manifest) + "\n").encode("utf-8"),
                                   content_type="application/json")
    # A replay of unchanged inputs reuses the newest pointer when it already names this run.
    existing = store.list_keys(GOLD_POINTER_PREFIX)
    newest = max(existing) if existing else ""
    if newest and f"-{gold_run_id}-" in newest.rsplit("/", 1)[-1]:
        pointer_key, pointer_existed = newest, True
    else:
        pointer = {"pointer_version": "1", "layer": "gold", "source": SOURCE, "domain": DOMAIN,
                   "published_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "gold_run_id": gold_run_id,
                   "manifest_key": manifest_put.key}
        body = (_canonical_json(pointer) + "\n").encode("utf-8")
        pointer_put = store.put_bytes(
            f"{GOLD_POINTER_PREFIX}published_at={now.strftime('%Y%m%dT%H%M%SZ')}-{gold_run_id}-"
            f"{hashlib.sha256(body).hexdigest()[:12]}.json",
            body, content_type="application/json",
        )
        pointer_key, pointer_existed = pointer_put.key, pointer_put.existed
    return {
        "status": "success",
        "gold_run_id": gold_run_id,
        "marts": {name: {"rows": m["rows"], "existed": m["existed"]} for name, m in marts.items()},
        "manifest_key": manifest_put.key,
        "pointer_key": pointer_key,
        "pointer_existed": pointer_existed,
        "dbt": dbt_result["statuses"],
    }


def read_gold(store: ObjectStore, mart: str) -> bytes | None:
    """Parquet bytes of one mart from the newest Gold pointer (None when nothing is published yet)."""
    pointers = store.list_keys(GOLD_POINTER_PREFIX)
    if not pointers:
        return None
    manifest = json.loads(store.get_bytes(json.loads(store.get_bytes(max(pointers)))["manifest_key"]))
    for entry in manifest["marts"]:
        if entry["dataset"] == mart:
            return store.get_bytes(entry["key"])
    return None


def main(argv: list[str] | None = None) -> int:
    # allow_abbrev=False: the homelab wrapper matches --data-lake-uri exactly, so no shorter spelling may work.
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                     allow_abbrev=False)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    args = parser.parse_args(argv)
    if not args.data_lake_uri:
        print(json.dumps({"status": "failed", "error": "no data lake URI"}))
        return 2
    try:
        result = run_property_marts(ObjectStore(args.data_lake_uri))
    except Exception as exc:  # noqa: BLE001 - report the class only; the log may be public
        print(json.dumps({"status": "failed", "error": type(exc).__name__}))
        return 1
    print(json.dumps(result, sort_keys=True, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
