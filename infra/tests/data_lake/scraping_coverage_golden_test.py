#!/usr/bin/env python3
"""Golden test: scraping_coverage.build_report / validate_config output stays byte-identical.

The expected output in infra/tests/fixtures/scraping_coverage_golden.json was recorded from the
code before build_report and validate_config were split into named steps. Re-record only when the
report contract changes on purpose:  python3 scraping_coverage_golden_test.py --record
"""

from __future__ import annotations

import copy
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import scraping_coverage as sc  # noqa: E402

GOLDEN = ROOT / "infra" / "tests" / "fixtures" / "scraping_coverage_golden.json"
NOW = datetime(2026, 8, 30, 12, 0, tzinfo=timezone.utc)


def _write(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")


def _touch(path: Path, modified: datetime = NOW) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"fixture")
    os.utime(path, (modified.timestamp(), modified.timestamp()))


def _manifest(lake: Path, batch: str, key: str, received_at: datetime) -> None:
    path = lake / "control" / "manifests" / "source=demo" / f"batch_id={batch}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"received_at": received_at.isoformat(), "bronze": {"key": key}}), encoding="utf-8")


def _product(pid: str, **over: object) -> dict:
    base: dict = {
        "id": pid, "name": f"{pid} data", "domain": "demo", "priority": "P1", "required": True,
        "decision": "decide", "owner": "owner-repo", "consumers": ["c"], "grain": "row",
        "retention": "evidence",
        "permission": {"status": "approved", "classification": "public", "basis": "terms"},
        "cron_tags": [f"tag-{pid}"],
        "sources": [{"job": f"job_{pid}", "quality_status": "verified",
                     "capture": {"paths": [f"capture/{pid}.csv"], "max_age_hours": 4}}],
        "lake": {"required": True, "datasets": [
            {"id": pid, "paths": [f"data/lake/bronze/domain=demo/dataset={pid}/part.parquet"], "max_age_hours": 4}]},
        "delivery": {"kind": "api", "contract_path": f"contracts/{pid}.yaml", "schema_version": "v1", "api_port": 8199},
        "next_action": f"act {pid}",
    }
    base.update(over)
    return base


def _rich_config() -> tuple[dict, dict]:
    products: list = [
        _product("alpha"),
        _product("beta", sources=[]),
        _product("gamma", priority="P0", sources=[
            {"job": "job_blocked", "capture": {"paths": ["capture/blocked.csv"], "max_age_hours": 4}},
            {"job": "job_planned", "capture": {"paths": ["capture/none.csv"], "max_age_hours": 4}},
            {"job": "job_unknown", "capture": {"paths": ["capture/none.csv"], "max_age_hours": 4}},
            {"job": "job_ghost", "capture": {"paths": ["capture/none.csv"], "max_age_hours": 4}},
        ]),
        _product("delta", priority="P2", sources=[
            {"job": "job_degraded", "quality_status": "sampled",
             "quality_note": "partial", "capture": {"paths": ["capture/delta.csv"], "max_age_hours": 4}},
            {"job": "job_delta_ok", "capture": {"paths": ["capture/stale.csv"], "max_age_hours": 4}},
        ]),
        _product("epsilon", required=False, cron_tags=[],
                 lake={"required": False, "datasets": []}, permission={"status": "pending"}),
        _product("collection-operations", cron_tags=["tag-ops"], sources=[
            {"job": "job_ops", "capture": {"paths": ["capture/ops.csv"], "max_age_hours": 4}}],
            delivery={"kind": "x", "contract_path": "contracts/mismatch.yaml", "schema_version": "v9"}),
        _product("zeta", permission={"status": "pending", "classification": "c", "basis": "b"},
                 sources=[{"job": "job_zeta", "capture": {"paths": ["capture/zeta.csv"], "max_age_hours": 4}},
                          {"job": "job_zeta2", "capture": {"paths": ["capture/missing.csv"], "max_age_hours": 4}}],
                 delivery={"kind": "x", "contract_path": "contracts/invalid.yaml"}),
        _product("eta", cron_tags=[], delivery={"kind": "x", "contract_path": "contracts/pending.yaml", "schema_version": "v1"},
                 sources=[{"job": "job_eta", "capture": {"paths": ["capture/eta.csv"], "max_age_hours": 4}}]),
        _product("theta", delivery={"kind": "x", "contract_path": "contracts/lifecycle.yaml", "schema_version": "v1"},
                 sources=[{"job": "job_theta", "capture": {"paths": ["capture/theta.csv"], "max_age_hours": 4}}],
                 lake={"required": True, "datasets": [
                     {"id": "l1", "paths": ["data/lake/bronze/domain=demo/dataset=theta/*.parquet"], "max_age_hours": 4},
                     {"id": "l2", "paths": ["data/lake/bronze/domain=demo/dataset=nothere/*.parquet"], "max_age_hours": 4},
                     "junk"]}),
        _product("iota", delivery={"kind": "x"}, lake={"required": True, "datasets": []},
                 sources=[{"job": "job_iota", "capture": {"paths": ["capture/iota.csv"], "max_age_hours": 4}}]),
        _product("kappa", delivery={"kind": "x", "contract_path": "contracts/missingfile.yaml"},
                 sources=[{"job": "job_kappa", "capture": {"paths": ["capture/kappa.csv"], "max_age_hours": 4}}]),
        "not-a-mapping",
    ]
    products[0]["sources"].append("junk")
    registry = {"schema_version": "fixture", "provenance": {"by": "test"}, "sources": [
        {"job": "job_alpha", "business": "b1", "source": "S1", "channel": "api", "schedule": "0 * * * *",
         "status": "active", "owner_repository": "r1"},
        {"job": "job_blocked", "business": "b2", "source": "S2", "channel": "scrape", "schedule": "1 * * * *", "status": "blocked"},
        {"job": "job_planned", "business": "b2", "source": "S3", "channel": "mcp", "status": "planned"},
        {"job": "job_unknown", "business": "b3", "status": "unknown"},
        {"job": "job_degraded", "business": "b3", "source": "S4", "channel": "api", "status": "migrated"},
        {"job": "job_delta_ok", "business": "b3", "status": "active"},
        {"job": "job_ops", "business": "b4", "status": "active", "channel": "api"},
        {"job": "job_zeta", "business": "b4", "status": "active"},
        {"job": "job_zeta2", "business": "b4", "status": "active"},
        {"job": "job_eta", "business": "b5", "status": "active"},
        {"job": "job_theta", "business": "b5", "status": "active"},
        {"job": "job_iota", "business": "b5", "status": "active"},
        {"job": "job_kappa", "business": "b5", "status": "active"},
        {"job": "job_unmapped", "business": "b6", "status": "active"},
        "junk",
    ]}
    cfg = {"schema_version": sc.SCHEMA_VERSION, "source_registry": {"path": "registry.yaml"},
           "scope": {"objective": "golden"}, "excluded_ingress": [{"id": "x"}], "products": products}
    return cfg, registry


def _populate(root: Path) -> None:
    for name in ("alpha", "blocked", "delta", "ops", "zeta", "eta", "theta", "iota", "kappa"):
        _touch(root / "capture" / f"{name}.csv")
    _touch(root / "capture" / "stale.csv", NOW - timedelta(hours=30))
    lake = root / "data" / "lake"
    for name in ("alpha", "theta", "eta", "zeta", "iota"):
        key = f"bronze/domain=demo/dataset={name}/part.parquet"
        _touch(lake / key)
        _manifest(lake, name, key, NOW - timedelta(hours=1 if name != "eta" else 40))
    _touch(lake / "bronze/domain=demo/dataset=theta/extra.parquet")  # uncommitted
    contracts = root / "contracts"
    contracts.mkdir(parents=True, exist_ok=True)
    (contracts / "alpha.yaml").write_text("schema_version: v1\n", encoding="utf-8")
    (contracts / "mismatch.yaml").write_text("schema_version: v1\n", encoding="utf-8")
    (contracts / "invalid.yaml").write_text("- list\n", encoding="utf-8")
    (contracts / "pending.yaml").write_text("schema_version: v1\nnot_yet_approved_for_collection: true\n", encoding="utf-8")
    (contracts / "lifecycle.yaml").write_text("schema_version: v1\nstatus: draft\n", encoding="utf-8")


def _render(report: dict) -> dict:
    return {
        "json": json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
        "markdown": sc.render_markdown(report),
        "text": sc.render_text(report),
    }


def report_scenarios() -> dict[str, dict]:
    out: dict[str, dict] = {}
    cfg, registry = _rich_config()

    def run(name: str, *, runtime: bool = False, snapshot: bool = False, explicit_registry: bool = True,
            crontab: str | None = "tag-alpha\ntag-ops\n", windows: set[str] | None = None,
            probe: bool = False, mutate=None, status: str | None = None, with_runtime: bool = False) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            c = copy.deepcopy(cfg)
            r = copy.deepcopy(registry)
            if runtime or with_runtime:
                c["source_registry"]["runtime_path"] = "runtime-registry.yaml"
            if mutate:
                mutate(c, r)
            _populate(root)
            _write(root / "requirements.yaml", c)
            if snapshot:
                r["kind"] = sc.SNAPSHOT_KIND
                r["schema_version"] = sc.SNAPSHOT_SCHEMA_VERSION
            _write(root / "registry.yaml", r)
            if runtime:
                _write(root / "runtime-registry.yaml", r)
            registry_arg = root / "registry.yaml" if explicit_registry else None
            with patch.object(sc, "_read_crontab", return_value=("tag-eta\n", "available")), \
                 patch.object(sc, "_read_windows_schedule", return_value=(windows or set(), "available")), \
                 patch.object(sc.socket, "create_connection", side_effect=OSError("closed")):
                try:
                    report = sc.build_report(
                        root, root / "requirements.yaml", registry_arg,
                        crontab_text=crontab, crontab_status=status, now=NOW, probe_api=probe,
                    )
                except sc.CoverageConfigError as exc:
                    out[name] = {"error": str(exc)}
                    return
            out[name] = _render(report)

    run("rich_explicit")
    run("rich_probe_status", probe=True, status="fixture")
    run("rich_no_crontab", crontab="")
    run("rich_probed_cron", crontab=None, windows={"alpha", "monitor", "zeta"})
    run("rich_runtime_registry", explicit_registry=False, runtime=True)
    run("rich_snapshot_fallback", explicit_registry=False, with_runtime=True)
    run("rich_snapshot_fallback_explicit", with_runtime=True)
    run("rich_configured_no_runtime", explicit_registry=False)
    run("rich_snapshot_kind", snapshot=True)
    run("rich_snapshot_runtime_missing", explicit_registry=False, snapshot=True, with_runtime=True)
    run("bad_registry_path", mutate=lambda c, r: c["source_registry"].update(path="../x.yaml"))
    run("bad_runtime_path", mutate=lambda c, r: c["source_registry"].update(runtime_path="/abs/x.yaml"))
    run("no_runtime_path", explicit_registry=False, snapshot=True)
    run("snapshot_kind_wrong_schema", snapshot=False, mutate=lambda c, r: r.update(kind=sc.SNAPSHOT_KIND))
    run("snapshot_fallback_wrong_kind", explicit_registry=False, with_runtime=True, mutate=lambda c, r: None)
    run("broken_config", mutate=lambda c, r: (c.update(schema_version="x"), c["products"][0].pop("owner")))
    run("no_products", mutate=lambda c, r: c.update(products=[]))
    run("no_required", mutate=lambda c, r: [p.update(required=False) for p in c["products"] if isinstance(p, dict)])
    return out


def _broken(mutate) -> list[str]:
    cfg, registry = _rich_config()
    cfg["products"] = [p for p in cfg["products"] if isinstance(p, dict) and p["id"] in ("alpha", "beta")]
    cfg["products"][1]["inventory_gap"] = True
    cfg["products"][0]["sources"] = cfg["products"][0]["sources"][:1]
    registry["sources"] = [{"job": "job_alpha", "status": "active"}]
    mutate(cfg, registry)
    return sc.validate_config(cfg, registry)


def validate_scenarios() -> dict[str, object]:
    out: dict[str, object] = {}
    cfg, registry = _rich_config()
    out["rich"] = sc.validate_config(cfg, registry)
    out["rich_no_registry"] = sc.validate_config(cfg)
    first = lambda c: c["products"][0]  # noqa: E731
    second = lambda c: c["products"][1]  # noqa: E731

    def m(name, fn):
        out[name] = _broken(fn)

    def runtime_unsafe(c, r):
        c["source_registry"]["runtime_path"] = "/x"

    m("valid", lambda c, r: None)
    m("schema_version", lambda c, r: c.update(schema_version="nope"))
    m("registry_cfg_not_dict", lambda c, r: c.update(source_registry="x"))
    m("registry_path_unsafe", lambda c, r: c["source_registry"].update(path="../x"))
    m("registry_path_missing", lambda c, r: c.update(source_registry={}))
    m("runtime_unsafe", runtime_unsafe)
    m("products_not_list", lambda c, r: c.update(products="x"))
    m("products_empty", lambda c, r: c.update(products=[]))
    m("product_not_mapping", lambda c, r: c["products"].append(5))
    m("product_no_id", lambda c, r: c["products"].append({"name": "x"}))
    m("product_blank_id", lambda c, r: c["products"].append({"id": "  "}))
    m("duplicate_id", lambda c, r: c["products"].append(copy.deepcopy(first(c))))
    for field in ("name", "domain", "decision", "owner", "retention", "next_action"):
        m(f"missing_{field}", lambda c, r, f=field: first(c).pop(f))
        m(f"blank_{field}", lambda c, r, f=field: first(c).update({f: " "}))
    m("priority", lambda c, r: first(c).update(priority="P9"))
    m("consumers_empty", lambda c, r: first(c).update(consumers=[]))
    m("consumers_missing", lambda c, r: first(c).pop("consumers"))
    m("permission_missing", lambda c, r: first(c).pop("permission"))
    for field in ("status", "classification", "basis"):
        m(f"permission_{field}", lambda c, r, f=field: first(c)["permission"].pop(f))
    m("sources_not_list", lambda c, r: first(c).update(sources="x"))
    m("sourceless_required", lambda c, r: second(c).pop("inventory_gap"))
    m("source_not_mapping", lambda c, r: first(c)["sources"].append("x"))
    m("source_no_job", lambda c, r: first(c)["sources"].append({"capture": {}}))
    m("source_blank_job", lambda c, r: first(c)["sources"].append({"job": " "}))
    m("source_dup_job", lambda c, r: second(c).update(sources=[copy.deepcopy(first(c)["sources"][0])]))
    m("source_gap_bool", lambda c, r: first(c)["sources"][0].update(inventory_gap="yes"))
    m("source_gap_true_unknown", lambda c, r: first(c)["sources"].append(
        {"job": "ghost", "inventory_gap": True, "capture": {"paths": ["a"], "max_age_hours": 1}}))
    m("source_unknown_job", lambda c, r: first(c)["sources"].append(
        {"job": "ghost2", "capture": {"paths": ["a"], "max_age_hours": 1}}))
    m("capture_missing", lambda c, r: first(c)["sources"][0].pop("capture"))
    m("capture_paths_empty", lambda c, r: first(c)["sources"][0]["capture"].update(paths=[]))
    m("capture_paths_unsafe", lambda c, r: first(c)["sources"][0]["capture"].update(paths=["../x", ".env", "/abs", 3]))
    m("capture_age_bad", lambda c, r: first(c)["sources"][0]["capture"].update(max_age_hours=0))
    m("capture_age_str", lambda c, r: first(c)["sources"][0]["capture"].update(max_age_hours="4"))
    m("capture_age_missing", lambda c, r: first(c)["sources"][0]["capture"].pop("max_age_hours"))
    m("cron_tags_bad", lambda c, r: first(c).update(cron_tags=["ok", "", 3]))
    m("lake_missing", lambda c, r: first(c).pop("lake"))
    m("lake_no_datasets", lambda c, r: first(c)["lake"].update(datasets=[]))
    m("lake_no_datasets_optional", lambda c, r: first(c)["lake"].update(datasets=[], required=False))
    m("lake_datasets_not_list", lambda c, r: first(c)["lake"].update(datasets="x"))
    m("lake_row_invalid", lambda c, r: first(c)["lake"]["datasets"].extend(["x", {"id": 3}, {}]))
    m("lake_paths_empty", lambda c, r: first(c)["lake"]["datasets"][0].update(paths=[]))
    m("lake_paths_unsafe", lambda c, r: first(c)["lake"]["datasets"][0].update(paths=["../x", "secrets/y"]))
    m("lake_age_bad", lambda c, r: first(c)["lake"]["datasets"][0].update(max_age_hours=-1))
    m("delivery_missing", lambda c, r: first(c).pop("delivery"))
    m("delivery_kind_bad", lambda c, r: first(c)["delivery"].update(kind=3))
    m("delivery_contract_unsafe", lambda c, r: first(c)["delivery"].update(contract_path="../x"))
    m("registry_sources_not_list", lambda c, r: r.update(sources="x"))
    m("registry_row_bad", lambda c, r: r["sources"].extend(["x", {"job": " "}, {"job": 3}]))
    m("registry_dup", lambda c, r: r["sources"].append({"job": "job_alpha", "status": "active"}))
    m("registry_no_status", lambda c, r: r["sources"].append({"job": "job_new"}))
    m("registry_blank_status", lambda c, r: r["sources"].append({"job": "job_new2", "status": " "}))
    m("registry_unmapped", lambda c, r: r["sources"].extend([{"job": "zz", "status": "a"}, {"job": "aa", "status": "a"}]))
    return out


def _load_golden() -> dict:
    return json.loads(GOLDEN.read_text(encoding="utf-8"))


class ScrapingCoverageGoldenTests(unittest.TestCase):
    def test_build_report_outputs_unchanged(self) -> None:
        golden = _load_golden()["reports"]
        actual = report_scenarios()
        self.assertEqual(sorted(golden), sorted(actual))
        for name, expected in golden.items():
            with self.subTest(name):
                self.assertEqual(actual[name], expected)

    def test_validate_config_messages_unchanged(self) -> None:
        golden = _load_golden()["validate"]
        actual = validate_scenarios()
        self.assertEqual(sorted(golden), sorted(actual))
        for name, expected in golden.items():
            with self.subTest(name):
                self.assertEqual(actual[name], expected)


if __name__ == "__main__":
    if "--record" in sys.argv:
        GOLDEN.parent.mkdir(parents=True, exist_ok=True)
        GOLDEN.write_text(
            json.dumps({"reports": report_scenarios(), "validate": validate_scenarios()},
                       ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        print("recorded", GOLDEN)
    else:
        unittest.main()
