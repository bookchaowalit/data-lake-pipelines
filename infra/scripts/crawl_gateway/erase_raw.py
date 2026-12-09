#!/usr/bin/env python3
"""Delete every raw API copy of a lane now: takedown or erasure request (SPEC-001 v2.1 R12).

    uv run python infra/scripts/crawl_gateway/erase_raw.py --lane marketplace-th-prices \\
      --lake-uri "$CRAWL_RAW_LAKE_URI" --actor owner --note "takedown 2026-12-09"

Cloud deletes need DATA_LAKE_CLOUD_WRITE_ENABLED=true, as for every lake write. Prints the count
only. The audit line goes to the gateway state directory. Exit codes: 0 ok, 3 usage.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from crawl_gateway import Gateway  # noqa: E402
from crawl_gateway.packet import _LANE  # noqa: E402
from crawl_gateway.raw import RawStore  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Erase a lane's raw API copies now (R12).")
    parser.add_argument("--lane", required=True)
    parser.add_argument("--lake-uri", default=os.environ.get("CRAWL_RAW_LAKE_URI", ""))
    parser.add_argument("--actor", required=True)
    parser.add_argument("--note", required=True)
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=Path(os.environ.get("CRAWL_STATE_DIR", Path.home() / ".cache" / "crawl-gateway")),
    )
    args = parser.parse_args(argv)
    if not args.lake_uri or not _LANE.match(args.lane):
        print("usage: --lake-uri and a valid --lane are required")
        return 3
    gateway = Gateway(
        coverage_path=ROOT / "systems" / "ai-data" / "scraping-data-coverage.yaml",
        packets_dir=ROOT / "systems" / "ai-data" / "crawl-legal-packets",
        state_dir=args.state_dir,
        hmac_key=os.urandom(32),
        raw_store=RawStore(ObjectStore(args.lake_uri)),
    )
    deleted = gateway.erase_raw(args.lane, actor=args.actor, note=args.note)
    print(f"raw objects deleted: {deleted}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
