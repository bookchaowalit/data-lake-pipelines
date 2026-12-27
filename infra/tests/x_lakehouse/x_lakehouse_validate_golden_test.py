#!/usr/bin/env python3
"""Golden test: x_lakehouse.validate.reconcile output stays identical (no database needed).

The expected output in infra/tests/fixtures/x_lakehouse_reconcile_golden.json was recorded from the
code before reconcile was split into named steps. The raw lake and Postgres are replaced by canned
tables and a scripted cursor. Re-record only on purpose:
    python3 x_lakehouse_validate_golden_test.py --record
"""

from __future__ import annotations

import json
import sys
import unittest
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from x_lakehouse import validate  # noqa: E402
from x_lakehouse.coerce import type_row  # noqa: E402
from x_lakehouse.pipeline import DatasetCheck, validate_rows  # noqa: E402
from x_lakehouse.schemas import CURATED, DATASETS  # noqa: E402

GOLDEN = ROOT / "infra" / "tests" / "fixtures" / "x_lakehouse_reconcile_golden.json"


def feed(i: str, collected: str = "2026-11-13 08:16", **kw: object) -> dict:
    return {"collected_at": collected, "requesting_chief": "c", "watch_type": "k", "watch_value": "v",
            "post_id": i, "query_id": "Q1", "likes": 1, **kw}


def signal(i: str, collected: str = "2026-11-13 08:20", **kw: object) -> dict:
    return {"post_id": i, "collected_at": collected, "domain": "D", **kw}


def claim(i: str, checked: str, by: str = "rule", **kw: object) -> dict:
    return {"claim_id": i, "claim": "x", "last_checked": checked, "checked_by": by, **kw}


def typed(name: str, cells: list[dict]) -> list:
    return [type_row(DATASETS[name], c, sheet_row=n + 2) for n, c in enumerate(cells)]


def raw_table(name: str, rows: list, *, extra: list | None = None, dup: bool = False,
              coerce_errors: bool = False, partition: date = date(2026, 11, 13)) -> pa.Table:
    ds = DATASETS[name]
    records = []
    for r in list(rows) + list(extra or []) + (list(rows[:1]) if dup else []):
        rec = dict(r.values)
        rec["_row_key"] = r.row_key
        rec["_partition_date"] = partition
        rec["_coerce_errors"] = '{"x": 1}' if coerce_errors and r is rows[0] else None
        records.append(rec)
    cols = ds.names + ["_row_key", "_partition_date", "_coerce_errors"]
    return pa.table({c: [rec.get(c) for rec in records] for c in cols})


class FakeCursor:
    def __init__(self, db: dict) -> None:
        self.db = db
        self.sql = ""

    def execute(self, sql: str) -> None:
        self.sql = sql

    def _table(self) -> str:
        return self.sql.split(".")[1].split()[0]

    def fetchall(self) -> list:
        first, second = self.db["rows"][self._table()]
        return list(second if self.sql.count(",") >= 2 else first)

    def fetchone(self) -> tuple:
        return (self.db["dup_post_ids"].get(self._table(), 0),)

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *exc: object) -> None:
        return None


class FakeConn:
    closed = False

    def __init__(self, db: dict) -> None:
        self.db = db

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.db)

    def close(self) -> None:
        FakeConn.closed = True


class Cfg:
    def __init__(self, db_url: str) -> None:
        self.db_url = db_url


def run(names: list[str], *, since: date | None = None, sheet: bool = True, cells: dict | None = None,
        raws: dict | None = None, db: dict | None = None, missing_tabs: list[str] | None = None,
        missing_columns: dict | None = None, use_load: bool = False) -> object:
    cells = cells or {}
    typed_rows = {n: typed(n, cells.get(n, [])) for n in names}
    checks = {n: DatasetCheck(n, DATASETS[n].tab, missing_columns=list((missing_columns or {}).get(n, []))) for n in names}
    for n in names:
        checks[n].rows_with_errors = 99  # preloaded counters must be reset by reconcile
    tables = {n: (raws or {}).get(n) for n in names}

    def read_dataset(store, prefix, ds, since_=None):
        return tables.get(ds.name)

    conn_db = db
    patches = [
        patch.object(validate, "open_store", return_value=(object(), "")),
        patch.object(validate, "read_dataset", side_effect=read_dataset),
        patch.object(validate.cur, "connect", side_effect=lambda url: FakeConn(conn_db)),
    ]
    if use_load:
        patches.append(patch.object(validate, "load", return_value=(typed_rows, {n: DatasetCheck(n, DATASETS[n].tab) for n in names}, missing_tabs or [])))
    for p in patches:
        p.start()
    try:
        FakeConn.closed = False
        kwargs: dict = {"sheet": sheet}
        if sheet and not use_load:
            kwargs["preloaded"] = (typed_rows, checks, missing_tabs or [])
        try:
            out = validate.reconcile(Cfg("postgres://fake" if db is not None else ""), names, since, "file:///x", **kwargs)
        except Exception as exc:  # recorded too: the failure mode is part of the behaviour
            return {"raised": f"{type(exc).__name__}: {exc}", "conn_closed": FakeConn.closed}
        return {"out": out, "conn_closed": FakeConn.closed}
    finally:
        for p in patches:
            p.stop()


def scenarios() -> dict[str, object]:
    out: dict[str, object] = {}
    names = ["x_feed", "x_signals", "claims", "x_query_plan", "x_post_context"]
    feed_cells = [feed("p1"), feed("p1", "2026-11-14 08:16"), feed("p2")]
    sig_cells = [signal("p1"), signal("p2"), signal("p2", "2026-11-14 09:00")]
    claim_cells = [claim("c1", "2026-11-13 08:00", "book"), claim("c1", "2026-11-13 09:00", "rule"),
                   claim("c2", "2026-11-13 08:00", "rule")]
    qp_cells = [{"query_id": "Q1", "query": "a", "runs": 1}, {"query_id": "Q2", "query": "b", "runs": "x"}]
    ctx_cells = [{"post_id": "p1", "ref_type": "q", "ref_post_id": "r1"}, {"post_id": "p1", "ref_type": "q", "ref_post_id": "r2"}]
    cells = {"x_feed": feed_cells, "x_signals": sig_cells, "claims": claim_cells, "x_query_plan": qp_cells, "x_post_context": ctx_cells}
    t = {n: typed(n, c) for n, c in cells.items()}
    raws_full = {
        "x_feed": raw_table("x_feed", t["x_feed"]),
        "x_signals": raw_table("x_signals", t["x_signals"][:2]),
        "claims": raw_table("claims", t["claims"], dup=True, coerce_errors=True),
        "x_post_context": raw_table("x_post_context", t["x_post_context"][:1], partition=date(2026, 11, 10)),
    }
    out["raw_only_no_db"] = run(names, cells=cells, raws=raws_full)
    out["raw_none"] = run(names, cells=cells, raws={})
    out["since_scoped"] = run(names, since=date(2026, 11, 14), cells=cells, raws=raws_full)
    out["since_old"] = run(names, since=date(2026, 11, 1), cells=cells, raws=raws_full)
    out["sheet_false"] = run(names, sheet=False, cells=cells, raws=raws_full)
    out["use_load"] = run(names, cells=cells, raws=raws_full, use_load=True)
    out["missing_tabs"] = run(names, cells=cells, raws=raws_full, missing_tabs=["X Feed"])
    out["missing_columns"] = run(names, cells=cells, raws=raws_full, missing_columns={"x_signals": ["opportunity_score"]})
    out["bad_coercion"] = run(["x_query_plan", "x_feed"], cells={"x_feed": [feed("p9", likes="abc"), feed("", "")], "x_query_plan": qp_cells},
                              raws={"x_feed": raw_table("x_feed", typed("x_feed", [feed("p9")]))})
    db_clean = {
        "rows": {
            "x_signals": ([("p1",), ("p2",)], [("p1", "2026-11-13 08:20", None)]),
            "claims": ([("c1",), ("c2",)], []),
            "x_query_plan": ([("Q1",), ("Q2",)], []),
        },
        "dup_post_ids": {},
    }
    ts = t["x_signals"][0].values["collected_at"]
    ts_old = t["claims"][0].values["last_checked"]
    db_dirty = {
        "rows": {
            "x_signals": ([("p1",)], [("p1", ts, ts), ("p3", None, None)]),
            "claims": ([("c1",)], [("c1", "book", ts_old), ("c9", "Book ", ts_old)]),
            "x_query_plan": ([("Q1",)], []),
        },
        "dup_post_ids": {"x_signals": 2},
    }
    out["db_clean"] = run(["x_signals", "claims", "x_query_plan"], cells=cells, raws=raws_full, db=db_clean)
    out["db_dirty"] = run(["x_signals", "claims", "x_query_plan"], cells=cells, raws=raws_full, db=db_dirty)
    out["db_dirty_since"] = run(["x_signals", "claims", "x_query_plan"], since=date(2026, 11, 14), cells=cells, raws=raws_full, db=db_dirty)
    out["db_sheet_false"] = run(["x_signals", "claims"], sheet=False, cells=cells, raws=raws_full, db=db_dirty)
    out["db_no_raw"] = run(["x_signals", "claims"], cells=cells, raws={}, db=db_dirty)
    out["db_error_closes"] = run(["x_signals"], cells=cells, raws=raws_full, db={"rows": {}, "dup_post_ids": {}})
    out["private_botonly"] = run(["x_bookmarks"], raws={"x_bookmarks": None})
    return out


def _golden() -> dict:
    return json.loads(GOLDEN.read_text(encoding="utf-8"))


def _dump(value: object) -> object:
    return json.loads(json.dumps(value, sort_keys=True, default=str))


class ReconcileGoldenTests(unittest.TestCase):
    def test_reconcile_outputs_unchanged(self) -> None:
        golden = _golden()
        actual = _dump(scenarios())
        self.assertEqual(sorted(golden), sorted(actual))
        for name, expected in golden.items():
            with self.subTest(name):
                self.assertEqual(actual[name], expected)


if __name__ == "__main__":
    if "--record" in sys.argv:
        GOLDEN.write_text(json.dumps(_dump(scenarios()), ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        print("recorded", GOLDEN)
    else:
        unittest.main()
