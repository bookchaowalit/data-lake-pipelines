#!/usr/bin/env python3
"""Read every source of the economy warehouse, keep the points in Bronze and write one snapshot.

Spec: docs/specs/economy.md. Sources: repository-catalog/registries/economy-sources.yaml (free, keyless, licensed).
A source that fails keeps its last good series, marked ``stale``; the run fails only when too many are down.
The log of this public repository shows counts, source ids and error types, never an answer.

    python infra/scripts/data_lake/economy/build.py --out economy.json                # local lake
    python infra/scripts/data_lake/economy/build.py --require-cloud --out economy.json # scheduled run
    python infra/scripts/data_lake/economy/build.py --check                            # registries only, offline
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[4]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.economy import analysis  # noqa: E402
from data_lake.economy.fetch import Fetch, SourceError, http_fetch  # noqa: E402
from data_lake.economy.model import (
    KEEP,
    MODULES,
    SCHEMA,
    Flow,
    Series,
    as_dict,
    check,
    from_dict,
)  # noqa: E402
from data_lake.economy.sources import COLLECTORS, Batch  # noqa: E402
from data_lake.ingest import canonical_json, ingest_records  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

DOMAIN = "market-intelligence"
DATASET = "economy_observations"
REGISTRIES = ROOT / "repository-catalog" / "registries"
DEFAULT_LAKE_URI = str(ROOT / "data" / "lake")
SNAPSHOT_PREFIX = "control/state/source=economy/dataset=snapshot/"
# More failed sources than this and the snapshot is not worth publishing.
MAX_FAILED_SHARE = 0.4
MAX_SNAPSHOT_BYTES = 6_000_000


class EconomyError(RuntimeError):
    """The registries or the snapshot break a rule of the spec."""


def load_registries(
    folder: Path = REGISTRIES,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    import yaml

    sources = yaml.safe_load(
        (folder / "economy-sources.yaml").read_text(encoding="utf-8")
    )
    cases = yaml.safe_load((folder / "economy-cases.yaml").read_text(encoding="utf-8"))[
        "cases"
    ]
    return sources, cases


def check_registries(
    registry: dict[str, Any], cases: list[dict[str, Any]]
) -> list[str]:
    bad = []
    ids = [s["id"] for s in registry["sources"]]
    if len(ids) != len(set(ids)):
        bad.append("a source id is used twice")
    for name in sorted(set(COLLECTORS) ^ set(ids)):
        bad.append(f"{name}: a reader and a registry row must come together")
    for s in registry["sources"]:
        for key in (
            "name",
            "publisher",
            "home",
            "licence",
            "licence_url",
            "attribution",
            "cadence",
        ):
            if not s.get(key):
                bad.append(f"{s['id']}: {key} is empty")
        if s.get("rights") not in ("open", "attribution", "facts-only"):
            bad.append(f"{s['id']}: rights are not cleared")
        if not isinstance(s.get("resale"), bool) or (
            s["resale"] and s.get("rights") not in ("open", "attribution")
        ):
            bad.append(f"{s['id']}: resale does not follow the rights")
        if not 0 < float(s.get("confidence", 0)) <= 1:
            bad.append(f"{s['id']}: confidence is outside 0-1")
        if any(
            not str(s.get(k, "")).startswith("https://")
            for k in ("home", "licence_url")
        ):
            bad.append(f"{s['id']}: links must be https")
    for gap in registry["missing"]:
        if gap["module"] not in MODULES:
            bad.append(f"missing: unknown module {gap['module']}")
    if len({c["id"] for c in cases}) != len(cases):
        bad.append("a case id is used twice")
    for case in cases:
        for h in case["hypotheses"]:
            if bool(h.get("signals")) == bool(h.get("no_data")):
                bad.append(
                    f"{case['id']}/{h['id']}: give signals or say why there is no data"
                )
            for rule in h.get("signals", []):
                if rule["expect"] not in ("up", "down", "same", "opposite"):
                    bad.append(f"{case['id']}/{h['id']}: expect")
    return bad


def unknown_series(cases: list[dict[str, Any]], known: set[str]) -> list[str]:
    """Series that a case names and no reader makes (a typing error, or a publisher that dropped a line)."""
    asked = {c["subject"] for c in cases}
    for case in cases:
        for h in case["hypotheses"]:
            asked |= {r["series"] for r in h.get("signals", [])} | set(
                h.get("receivers", [])
            )
    return sorted(asked - known)


def tidy(value: float) -> float:
    """Six meaningful digits: more would claim a precision that no publisher gives."""
    return float(f"{value:.6g}")


def collect(
    fetch: Fetch, only: list[str] | None = None
) -> tuple[dict[str, Batch], dict[str, str]]:
    good: dict[str, Batch] = {}
    failed: dict[str, str] = {}
    for name, reader in COLLECTORS.items():
        if only and name not in only:
            continue
        try:
            batch = reader(fetch)
            broken = {s.id: why for s in batch.series if (why := check(s))}
            if broken:
                raise SourceError(f"series break the contract: {broken}")
            named = {s.source for s in batch.series} | {f.source for f in batch.flows}
            if named != {name}:
                raise SourceError("a series names another source")
            good[name] = batch
        except Exception as exc:  # noqa: BLE001 - one source may not stop the others
            failed[name] = (
                f"{type(exc).__name__}: {exc}"
                if isinstance(exc, SourceError)
                else type(exc).__name__
            )
    return good, failed


def newest(store: ObjectStore, prefix: str) -> Any:
    """The last state written under a prefix. Lake objects never change, so every run adds one of its own."""
    keys = [k for k in store.list_keys(prefix) if k.endswith(".json")]
    return json.loads(store.get_bytes(max(keys))) if keys else None


def state_key(prefix: str, seen_at: str) -> str:
    return f"{prefix}run={seen_at[:19].replace(':', '')}Z.json"


def store_points(
    store: ObjectStore, uri: str, name: str, batch: Batch, seen_at: str
) -> int:
    """Write the points that are new or revised since the last run, so that every revision stays readable."""
    prefix = f"control/state/source={name}/dataset={DATASET}/"
    old: dict[str, str] = newest(store, prefix) or {}
    rows, new = [], {}
    for s in batch.series:
        text = canonical_json([[p, tidy(v)] for p, v in s.points])
        new[s.id] = hashlib.sha256(text.encode()).hexdigest()
        if old.get(s.id) == new[s.id]:
            continue
        rows.append(
            {
                "id": f"{s.id}@{new[s.id][:16]}",
                "series_id": s.id,
                "name": s.name,
                "module": s.module,
                "level": s.level,
                "entity": s.entity,
                "unit": s.unit,
                "freq": s.freq,
                "kind": s.kind,
                "status": s.status,
                "last_period": s.points[-1][0],
                "seen_at": seen_at,
                "points": [[p, tidy(v)] for p, v in s.points],
            }
        )
    if rows:
        ingest_records(
            rows,
            source=name,
            domain=DOMAIN,
            dataset=DATASET,
            data_lake_uri=uri,
            source_record_id_field="id",
            event_time_field="seen_at",
            metadata={"provider": name, "registry": "economy-sources.yaml"},
            privacy_class="public",
            retention_class="operational",
        )
        store.put_bytes(
            state_key(prefix, seen_at),
            canonical_json({**old, **new}).encode(),
            content_type="application/json",
        )
    return len(rows)


def make_snapshot(
    good: dict[str, Batch],
    failed: dict[str, str],
    registry: dict[str, Any],
    cases: list[dict[str, Any]],
    *,
    now: datetime,
    previous: dict[str, Any] | None = None,
) -> dict[str, Any]:
    today = now.date()
    rows = {s["id"]: s for s in registry["sources"]}
    series: dict[str, Series] = {}
    flows: list[Flow] = []
    flow_rows: list[dict[str, Any]] = []
    states: dict[str, dict[str, Any]] = {}
    carried: dict[
        str, dict[str, Any]
    ] = {}  # kept points are cut short, so their measures are kept too
    before = {s["id"]: s for s in (previous or {}).get("sources", [])}
    for name in rows:
        if name in good:
            for s in good[name].series:
                if s.id in series:
                    raise EconomyError(f"two sources give {s.id}")
                series[s.id] = s
            flows += good[name].flows
            for r in (previous or {}).get("series", []):
                if r["source"] == name and r["id"] in good[name].unread:
                    series[r["id"]] = from_dict(r)
                    carried[r["id"]] = r["latest"]
            states[name] = {
                "state": "ok",
                "checked_at": now.isoformat(timespec="seconds"),
                "error": None,
            }
        else:
            kept = [
                r for r in (previous or {}).get("series", []) if r["source"] == name
            ]
            for r in kept:
                series[r["id"]] = from_dict(r)
                carried[r["id"]] = r["latest"]
            flow_rows += [
                f for f in (previous or {}).get("flows", []) if f["source"] == name
            ]
            states[name] = {
                "state": "stale" if kept else "down",
                "checked_at": before.get(name, {}).get("checked_at"),
                "error": failed.get(name, "not asked").split(":")[0],
            }

    measures = {
        sid: carried.get(sid) or analysis.measure(s) for sid, s in series.items()
    }
    sure = {
        sid: analysis.confidence(s, float(rows[s.source]["confidence"]), today)
        for sid, s in series.items()
    }
    out_series = []
    for sid in sorted(series):
        s = series[sid]
        row = as_dict(s)
        row["points"] = [[p, tidy(v)] for p, v in s.points[-KEEP[s.freq] :]]
        m = measures[sid]
        row["latest"] = {
            k: tidy(v) if isinstance(v, float) else v for k, v in m.items()
        }
        row["confidence"] = sure[sid]
        row["fresh"] = analysis.is_fresh(s, today)
        out_series.append(row)
    for f in flows:
        flow_rows.append(
            {
                "id": f.id,
                "source": f.source,
                "name": f.name,
                "module": f.module,
                "unit": f.unit,
                "period": f.period,
                "status": f.status,
                "note": f.note,
                "confidence": float(rows[f.source]["confidence"]),
                "links": [
                    {"source": x.source, "target": x.target, "value": tidy(x.value)}
                    for x in f.links
                ],
            }
        )
    out_sources = []
    for name, row in rows.items():
        periods = [s.points[-1][0] for s in series.values() if s.source == name]
        out_sources.append(
            {
                **{
                    k: row[k]
                    for k in (
                        "id",
                        "name",
                        "publisher",
                        "home",
                        "licence",
                        "licence_url",
                        "rights",
                        "resale",
                        "attribution",
                        "cadence",
                        "confidence",
                    )
                },
                **states[name],
                "series": len(periods),
                "last_period": max(periods, default=None),
            }
        )
    snapshot = {
        "schema": SCHEMA,
        "generated_at": now.isoformat(timespec="seconds"),
        "modules": MODULES,
        "sources": out_sources,
        "refused": registry["refused"],
        "series": out_series,
        "flows": sorted(flow_rows, key=lambda f: f["id"]),
        "assets": analysis.asset_rotation(measures, series, today),
        "industries": analysis.industries(measures, series, today),
        "industry_measures": {
            k: name for k, (_, name) in analysis.INDUSTRY_MEASURES.items()
        },
        "cases": analysis.attribution(cases, measures, series, sure),
        "changes": analysis.significant(measures, series, sure, today),
        "coverage": analysis.coverage(series, registry["missing"], today),
    }
    problems = check_snapshot(snapshot)
    if problems:
        raise EconomyError("; ".join(problems[:5]))
    return snapshot


def check_snapshot(snapshot: dict[str, Any]) -> list[str]:
    """The rules that keep an invented flow out of the snapshot."""
    bad = []
    if snapshot.get("schema") != SCHEMA:
        bad.append("schema")
    sources = {s["id"] for s in snapshot["sources"]}
    ids = {s["id"] for s in snapshot["series"]}
    if len(ids) != len(snapshot["series"]):
        bad.append("a series id is used twice")
    for s in snapshot["series"]:
        if s["source"] not in sources:
            bad.append(f"{s['id']}: no source")
        if not 0 < s["confidence"] <= 1:
            bad.append(f"{s['id']}: confidence")
        if s["status"] not in ("observed", "estimated"):
            bad.append(f"{s['id']}: status")
    for f in snapshot["flows"]:
        if f["source"] not in sources:
            bad.append(f"{f['id']}: a flow without a source")
        if not f["links"] or any(
            not x["value"] > 0 or x["source"] == x["target"] for x in f["links"]
        ):
            bad.append(f"{f['id']}: links must be positive and between two holders")
        if len(str(f["period"])) < 4:
            bad.append(f"{f['id']}: period")
    for c in snapshot["cases"]:
        if not c.get("unidentified"):
            bad.append(f"{c['id']}: the unidentified part is missing")
        for h in c["hypotheses"]:
            if h["confidence"] > analysis.HYPOTHESIS_CAP:
                bad.append(f"{c['id']}/{h['id']}: a hypothesis is too sure of itself")
            if h["verdict"] in ("supported", "contradicted") and not any(
                x["result"] in ("supports", "contradicts") for x in h["signals"]
            ):
                bad.append(f"{c['id']}/{h['id']}: a verdict without evidence")
    used = {r["series"] for r in snapshot["changes"]} | {
        a[k] for a in snapshot["assets"] for k in ("position", "price") if k in a
    }
    used |= {f["series"] for a in snapshot["assets"] for f in a["flows"]}
    used |= {sid for r in snapshot["industries"] for sid in r["cells"].values()}
    if used - ids:
        bad.append("an analysis names a series that is not in the snapshot")
    return bad


def run(args: argparse.Namespace, fetch: Fetch, now: datetime) -> dict[str, Any]:
    registry, cases = load_registries()
    problems = check_registries(registry, cases)
    if problems:
        raise EconomyError("; ".join(problems))
    if args.check:
        return {
            "status": "ok",
            "sources": len(registry["sources"]),
            "cases": len(cases),
        }
    store = ObjectStore(args.data_lake_uri)
    previous = newest(store, SNAPSHOT_PREFIX)
    good, failed = collect(fetch, args.only)
    snapshot = make_snapshot(good, failed, registry, cases, now=now, previous=previous)
    down = [s["id"] for s in snapshot["sources"] if s["state"] != "ok"]
    text = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    if len(text.encode()) > MAX_SNAPSHOT_BYTES:
        raise EconomyError("snapshot too large")
    written = 0
    if not args.dry_run:
        for name, batch in good.items():
            written += store_points(
                store,
                args.data_lake_uri,
                name,
                batch,
                now.isoformat(timespec="seconds"),
            )
        if not args.only and len(down) <= MAX_FAILED_SHARE * len(COLLECTORS):
            key = state_key(SNAPSHOT_PREFIX, now.isoformat(timespec="seconds"))
            store.put_bytes(key, text.encode(), content_type="application/json")
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    report = {
        "status": "degraded" if down else "ok",
        "sources_ok": len(snapshot["sources"]) - len(down),
        "sources_down": {name: failed.get(name, "not asked") for name in down},
        "series_unread": {
            sid: why for b in good.values() for sid, why in b.unread.items()
        },
        "series": len(snapshot["series"]),
        "flows": len(snapshot["flows"]),
        "cases": len(snapshot["cases"]),
        "changes": len(snapshot["changes"]),
        "series_written": written,
        "unknown_series": unknown_series(cases, {s["id"] for s in snapshot["series"]}),
        "bytes": len(text.encode()),
    }
    if not args.only and len(down) > MAX_FAILED_SHARE * len(COLLECTORS):
        report["status"] = "failed"
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--data-lake-uri",
        default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", DEFAULT_LAKE_URI),
    )
    parser.add_argument(
        "--require-cloud", action="store_true", help="fail unless the lake URI is s3://"
    )
    parser.add_argument(
        "--only",
        action="append",
        choices=sorted(COLLECTORS),
        help="read these sources only; the kept snapshot stays",
    )
    parser.add_argument("--out", help="write the snapshot to this file")
    parser.add_argument(
        "--cache", type=Path, help="keep answers in this folder (development)"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="write nothing to the lake"
    )
    parser.add_argument(
        "--check", action="store_true", help="check the registries, ask nothing"
    )
    return parser


def main(argv: list[str] | None = None, fetch: Fetch | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.data_lake_uri = (args.data_lake_uri or "").strip()
    if not args.data_lake_uri or (
        args.require_cloud and not args.data_lake_uri.startswith("s3://")
    ):
        print(json.dumps({"status": "error", "error": "LakeUriNotConfigured"}))
        return 2
    try:
        report = run(args, fetch or http_fetch(args.cache), datetime.now(timezone.utc))
    except EconomyError as exc:
        print(json.dumps({"status": "error", "error": str(exc)}, ensure_ascii=False))
        return 2
    except Exception as exc:  # noqa: BLE001 - public log: the error type only
        print(json.dumps({"status": "error", "error": type(exc).__name__}))
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] in ("ok", "degraded") else 1


if __name__ == "__main__":
    sys.exit(main())
