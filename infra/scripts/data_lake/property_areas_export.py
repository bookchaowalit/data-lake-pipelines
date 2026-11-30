#!/usr/bin/env python3
"""Districts the property marts know → workers/meta-capture/src/property-areas.json (docs/specs/property-leads.md).

The meta-capture bot matches district names in a shared post and shows the district's median Treasury appraisal.
The Worker has no lake access, so this file is generated from the newest property Gold run and committed.
Rerun after a new appraisal round: `python infra/scripts/data_lake/property_areas_export.py`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake import property_bi_site  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

DEFAULT_OUT = ROOT / "workers" / "meta-capture" / "src" / "property-areas.json"


def export(store: ObjectStore, out: Path) -> dict[str, object]:
    snapshot = property_bi_site.load_snapshot(store)
    medians = {(d["province"], d["district"]): int(d["price_median"]) for d in snapshot.districts}
    places = sorted({(p["province"], p["district"]) for p in snapshot.projects if p["district"] != property_bi_site.UNKNOWN})
    areas = [
        {"district": district, "province": province, "slug": property_bi_site.slug(district),
         "province_slug": property_bi_site.slug(province), "median": medians.get((province, district))}
        for province, district in places
    ]
    body = {"gold_run_id": snapshot.gold_run_id, "areas": areas}
    with tempfile.NamedTemporaryFile("w", dir=out.parent, delete=False, encoding="utf-8") as handle:
        handle.write(json.dumps(body, ensure_ascii=False, indent=1, sort_keys=True) + "\n")
    os.replace(handle.name, out)
    return {"gold_run_id": snapshot.gold_run_id, "areas": len(areas)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()
    if not args.data_lake_uri:
        print(json.dumps({"status": "failed", "error": "no data lake URI"}))
        return 2
    print(json.dumps({"status": "ok", **export(ObjectStore(args.data_lake_uri), args.out)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
