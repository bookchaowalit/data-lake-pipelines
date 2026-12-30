#!/usr/bin/env python3
"""Reconcile Sheet vs raw Parquet vs Postgres. Read-only everywhere.

Per dataset: Sheet rows, raw rows and distinct ``_row_key``s, Postgres rows; Sheet keys missing
from raw; duplicate post_id in Sheet / raw / curated (X Feed repeats are reported, not failed); null
rates; rows carrying coercion errors.
Exit 1 on any failure (missing tab/column, coercion errors, duplicate keys, Sheet rows missing
from raw, raw or Sheet keys missing from Postgres), with the reasons — the daily parallel-run check.

    python -m x_lakehouse.validate                 # uses X_LAKE_URI and X_LAKE_DB_URL
    python -m x_lakehouse.validate --since 2026-11-05   # only Sheet rows ingested on/after a date
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = "x_lakehouse"

import pyarrow.compute as pc  # noqa: E402

from . import curated as cur  # noqa: E402
from .backfill import load  # noqa: E402
from .config import Config  # noqa: E402
from .lake import ingest_date, open_store, read_dataset  # noqa: E402
from .pipeline import DatasetCheck, feed_index, partition_values, validate_rows  # noqa: E402
from .schemas import CURATED, DATASETS, PG_SCHEMA, X_FEED  # noqa: E402

REPEATABLE_POST_ID = frozenset({X_FEED.name})  # see the reasons in reconcile()


def _scope_rows(ds: Any, rows: list[Any], since: date | None, store: Any, prefix: str,
                feed_ts: dict[Any, Any]) -> list[Any]:
    """Only the Sheet rows ingested on/after ``since`` (all rows without it)."""
    if since and ds.raw and ds.ingest_ts is None:
        # No timestamp column: scope by the partition each row was actually stored in.
        # Rows not in raw at all stay in scope, so they are reported as missing.
        stored_on: dict[str, date] = {}
        full = read_dataset(store, prefix, ds)
        if full is not None:
            stored_on = dict(zip(full.column("_row_key").to_pylist(),
                                 full.column("_partition_date").to_pylist()))
        return [r for r in rows if r.row_key not in stored_on or stored_on[r.row_key] >= since]
    if since:
        parts = partition_values(ds, rows, feed_ts)
        return [r for r, ts in zip(rows, parts) if ingest_date(ts, date.max) >= since]
    return rows


def _raw_checks(n: str, ds: Any, rows: list[Any], store: Any, prefix: str, since: date | None,
                rep: dict[str, Any]) -> Any:
    """Sheet rows vs the raw Parquet of one dataset; fills ``rep`` and returns the raw table."""
    tbl = read_dataset(store, prefix, ds, since)
    raw_keys = set(tbl.column("_row_key").to_pylist()) if tbl is not None else set()
    rep["raw_rows"] = 0 if tbl is None else tbl.num_rows
    rep["raw_distinct_keys"] = len(raw_keys)
    rep["raw_duplicate_keys"] = rep["raw_rows"] - len(raw_keys)
    missing = [r.sheet_row for r in rows if r.row_key not in raw_keys]
    rep["sheet_rows_missing_from_raw"] = len(missing)
    rep["missing_sample_sheet_rows"] = missing[:10]
    if tbl is not None and "post_id" in ds.kinds and n not in ("x_post_context", "x_analyses"):
        ids = tbl.column("post_id")
        rep["raw_duplicate_post_ids"] = len(ids) - ids.null_count - len(pc.unique(ids.drop_null()))
    if tbl is not None:
        rep["raw_rows_with_coerce_errors"] = tbl.num_rows - tbl.column("_coerce_errors").null_count
    return tbl


def _postgres_missing_keys(conn: Any, n: str, c: Any, ds: Any, rows: list[Any], tbl: Any,
                           rep: dict[str, Any]) -> None:
    # Expected keys: the scoped Sheet rows plus, for raw-backed tables, the scoped raw rows
    # (after cutover the lake is the only writer, so raw is what Postgres must match).
    expected = {tuple(r.values.get(k) for k in c.pk) for r in rows}
    if ds.raw and tbl is not None:
        expected |= set(zip(*(tbl.column(k).to_pylist() for k in c.pk)))
    expected = {k for k in expected if all(v is not None for v in k)}
    with conn.cursor() as q:
        q.execute(f"select {', '.join(c.pk)} from {PG_SCHEMA}.{n}")
        stored = {tuple(row) for row in q.fetchall()}
    pg_missing = sorted(expected - stored)
    rep["postgres_rows"] = len(stored)
    rep["postgres_missing_keys"] = len(pg_missing)
    rep["postgres_missing_sample"] = [list(k) for k in pg_missing[:5]]


def _postgres_stale_versions(conn: Any, n: str, c: Any, ds: Any, rows: list[Any], tbl: Any,
                             rep: dict[str, Any]) -> None:
    # A newer version can reach raw while its upsert fails: the key exists, the row is stale.
    gcol = c.protect[0] if c.protect else c.version
    pairs = [(tuple(r.values.get(k) for k in c.pk), r.values.get(c.version), r.values.get(gcol))
             for r in rows]
    if ds.raw and tbl is not None:
        pairs += list(zip(zip(*(tbl.column(k).to_pylist() for k in c.pk)),
                          tbl.column(c.version).to_pylist(), tbl.column(gcol).to_pylist()))
    pairs = [(pk, v, g) for pk, v, g in pairs if v is not None and all(x is not None for x in pk)]
    with conn.cursor() as q:
        q.execute(f"select {', '.join(c.pk)}, {gcol}, {c.version} from {PG_SCHEMA}.{n}")
        stored_rows = [(tuple(row[:-2]), row[-2], row[-1]) for row in q.fetchall()]
    stored_v = {pk: v for pk, _, v in stored_rows}
    # Protected claims: once Book checked a claim (stored or any version), only Book's
    # versions are eligible; the newest eligible one is what Postgres must hold.
    prot = cur.protected_pks(c, [(pk, g) for pk, g, _ in stored_rows] + [(pk, g) for pk, _, g in pairs])
    newest: dict[tuple[Any, ...], Any] = {}
    held: set[tuple[Any, ...]] = set()
    for pk, v, g in pairs:
        if pk in prot and not cur.is_protected_value(c, g):
            held.add(pk)
            continue
        if pk not in newest or v > newest[pk]:
            newest[pk] = v
    stale = sorted(pk for pk, v in newest.items()
                   if pk in stored_v and (stored_v[pk] is None or stored_v[pk] < v))
    rep["postgres_protected_held"] = len(held)
    rep["postgres_stale_versions"] = len(stale)
    rep["postgres_stale_sample"] = [list(k) for k in stale[:5]]


def _postgres_checks(conn: Any, n: str, c: Any, ds: Any, rows: list[Any], tbl: Any,
                     rep: dict[str, Any]) -> None:
    """Raw / Sheet keys and versions vs the curated Postgres table; fills ``rep``."""
    _postgres_missing_keys(conn, n, c, ds, rows, tbl, rep)
    if c.version:
        _postgres_stale_versions(conn, n, c, ds, rows, tbl, rep)
    if "post_id" in c.pk:
        with conn.cursor() as q:
            q.execute(f"select count(*) - count(distinct post_id) from {PG_SCHEMA}.{n}")
            rep["postgres_duplicate_post_ids"] = int(q.fetchone()[0])


def _failure_reasons(n: str, chk: DatasetCheck, rep: dict[str, Any], missing_tabs: list[str]) -> list[str]:
    reasons = []
    if n in missing_tabs or DATASETS[n].tab in missing_tabs:
        reasons.append("tab not found")
    if chk.missing_columns:
        reasons.append(f"missing columns {chk.missing_columns}")
    if chk.rows_with_errors:
        reasons.append(f"{chk.rows_with_errors} Sheet rows with coercion errors {chk.coerce_errors}")
    if rep.get("raw_rows_with_coerce_errors"):  # after cutover raw may hold rows the Sheet never had
        reasons.append(f"{rep['raw_rows_with_coerce_errors']} raw rows with coercion errors")
    if chk.duplicate_keys:
        reasons.append(f"{chk.duplicate_keys} duplicate natural keys in the Sheet")
    # X Feed is an observation log: one post matched by two watches, or seen again later, is
    # two rows with different natural keys (raw keeps both, readers take the newest). Its
    # post_id repeats are reported, not failed; duplicate natural keys still fail.
    if chk.duplicate_post_ids and n not in REPEATABLE_POST_ID:
        reasons.append(f"{chk.duplicate_post_ids} duplicate post_id in the Sheet")
    if rep.get("sheet_rows_missing_from_raw"):
        reasons.append(f"{rep['sheet_rows_missing_from_raw']} Sheet rows missing from raw")
    if rep.get("raw_duplicate_keys"):
        reasons.append(f"{rep['raw_duplicate_keys']} duplicate _row_key in raw")
    if rep.get("postgres_missing_keys"):
        reasons.append(f"{rep['postgres_missing_keys']} keys missing from Postgres")
    if rep.get("postgres_stale_versions"):
        reasons.append(f"{rep['postgres_stale_versions']} Postgres rows older than raw/Sheet "
                       f"({CURATED[n].version})")
    if rep.get("postgres_duplicate_post_ids"):
        reasons.append(f"{rep['postgres_duplicate_post_ids']} duplicate post_id in Postgres")
    return reasons


def _reconcile_dataset(n: str, rows: list[Any], chk: DatasetCheck, since: date | None, store: Any,
                       prefix: str, conn: Any, missing_tabs: list[str]) -> dict[str, Any]:
    ds = DATASETS[n]
    validate_rows(ds, rows, chk, sample=0)
    rep: dict[str, Any] = {"sheet_rows": len(rows), "coerce_error_rows": chk.rows_with_errors,
                           "duplicate_post_ids_sheet": chk.duplicate_post_ids,
                           "null_rate": chk.null_rate}
    tbl = None
    if ds.raw:
        tbl = _raw_checks(n, ds, rows, store, prefix, since, rep)
    if conn is not None and n in CURATED:
        _postgres_checks(conn, n, CURATED[n], ds, rows, tbl, rep)
    reasons = _failure_reasons(n, chk, rep, missing_tabs)
    rep["reasons"] = reasons
    rep["ok"] = not reasons
    return rep


def reconcile(cfg: Config, names: list[str], since: date | None, lake_uri: str | None, *,
              sheet: bool = True, preloaded: tuple[Any, Any, list[str]] | None = None) -> dict[str, Any]:
    """``sheet=False``: raw vs Postgres only (after cutover the Sheet no longer grows).
    ``preloaded``: the ``backfill.load`` result, to reuse one Sheet read.
    Datasets without a Sheet tab (the bot-only ones) are checked in raw only: they have no curated table."""
    if not sheet:
        typed, checks, missing_tabs = {}, {n: DatasetCheck(n, DATASETS[n].tab) for n in names}, []
    elif preloaded is not None:
        typed, checks, missing_tabs = preloaded
        checks = {n: DatasetCheck(n, DATASETS[n].tab, missing_columns=list(checks[n].missing_columns))
                  for n in names}  # fresh counters: validate_rows below fills them
    else:
        typed, checks, missing_tabs = load(cfg, names)
    store, prefix = open_store(cfg, lake_uri)
    conn = cur.connect(cfg.db_url) if cfg.db_url else None
    feed_ts = {k: v.get("collected_at") for k, v in feed_index(typed.get(X_FEED.name, [])).items()}
    out: dict[str, Any] = {"missing_tabs": missing_tabs, "datasets": {}}
    try:
        for n in names:
            rows = _scope_rows(DATASETS[n], typed.get(n, []), since, store, prefix, feed_ts)
            out["datasets"][n] = _reconcile_dataset(n, rows, checks[n], since, store, prefix, conn, missing_tabs)
    finally:
        if conn is not None:
            conn.close()
    out["ok"] = all(r["ok"] for r in out["datasets"].values()) and not missing_tabs
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--datasets", default=",".join(DATASETS))
    p.add_argument("--since", type=date.fromisoformat)
    p.add_argument("--lake-uri")
    p.add_argument("--raw-only", action="store_true",
                   help="check Sheet vs raw only; Postgres is reported as not checked")
    args = p.parse_args(argv)
    cfg = Config()
    names = [n for n in args.datasets.split(",") if n]
    if not args.raw_only and not cfg.db_url and any(n in CURATED for n in names):
        p.error("set X_LAKE_DB_URL to check the curated layer, or pass --raw-only")
    if args.raw_only:
        cfg.env = {k: v for k, v in cfg.env.items() if k != "X_LAKE_DB_URL"}
    report = reconcile(cfg, names, args.since, args.lake_uri)
    if args.raw_only:
        print("raw-only: Postgres NOT checked")
    print(f"{'dataset':22} {'sheet':>7} {'raw':>7} {'missing':>7} {'pg':>7} {'pgMiss':>7} {'dupPost':>7} {'coerceErr':>9}  ok")
    for n, r in report["datasets"].items():
        dup = max(r.get("duplicate_post_ids_sheet") or 0, r.get("raw_duplicate_post_ids") or 0,
                  r.get("postgres_duplicate_post_ids") or 0)
        print(f"{n:22} {r['sheet_rows']:>7} {r.get('raw_rows', '-'):>7} {r.get('sheet_rows_missing_from_raw', '-'):>7} "
              f"{r.get('postgres_rows', '-'):>7} {r.get('postgres_missing_keys', '-'):>7} {dup:>7} "
              f"{max(r['coerce_error_rows'], r.get('raw_rows_with_coerce_errors') or 0):>9}  {'ok' if r['ok'] else 'FAIL: ' + '; '.join(r['reasons'])}")
    print(json.dumps({"ok": report["ok"], "missing_tabs": report["missing_tabs"]}))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
