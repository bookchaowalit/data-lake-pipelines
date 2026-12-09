#!/usr/bin/env python3
"""Run lane `marketplace-th-prices` (Shopee Affiliate Open API) for a keyword watchlist.

Phase 1 trial runner: writes minimised records to a local JSONL file; Bronze landing on R2 is
Phase 2. Prints counts and reason codes only (public log rule R11).

With --raw-lake-uri (or CRAWL_RAW_LAKE_URI) and a packet that sets raw_retention.keep_raw, each
API body is also kept as received under landing/raw/crawl/<lane>/ for 30 days (SPEC-001 v2.1
R6, R10). The run is refused before any call unless the bucket's lifecycle rule is in place.

    infisical run --projectId "$INFISICAL_PROJECT_ID" --env dev --path /crawl-gateway/shopee --silent -- \\
      uv run python infra/scripts/crawl_gateway/run_marketplace_prices.py \\
        --keyword "นาฬิกา seiko" --out /tmp/prices.jsonl

Exit codes: 0 ok, 2 refused or suspended (reason printed), 3 usage.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from crawl_gateway import CrawlRefusal, Gateway  # noqa: E402
from crawl_gateway.adapters.shopee_affiliate import Credentials, ShopeeAffiliateClient  # noqa: E402
from crawl_gateway.raw import RawStore  # noqa: E402
from data_lake.storage import ObjectStore, StorageError  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run lane marketplace-th-prices for a keyword watchlist.")
    parser.add_argument(
        "--keyword",
        action="append",
        required=True,
        help="repeat for each watchlist keyword",
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=Path(os.environ.get("CRAWL_STATE_DIR", Path.home() / ".cache" / "crawl-gateway")),
    )
    parser.add_argument("--max-pages", type=int, default=1)
    parser.add_argument(
        "--raw-lake-uri",
        default=os.environ.get("CRAWL_RAW_LAKE_URI", ""),
        help="s3://bucket or file:///path; keeps raw API bodies when the packet allows it",
    )
    args = parser.parse_args(argv)
    raw_store = RawStore(ObjectStore(args.raw_lake_uri)) if args.raw_lake_uri else None

    key = os.environ.get("CRAWL_HMAC_KEY", "")
    gateway = Gateway(
        coverage_path=ROOT / "systems" / "ai-data" / "scraping-data-coverage.yaml",
        packets_dir=ROOT / "systems" / "ai-data" / "crawl-legal-packets",
        state_dir=args.state_dir,
        hmac_key=hashlib.sha256(key.encode()).digest() if key else os.urandom(32),
        raw_store=raw_store,
    )
    total = 0
    lines: list[str] = []
    try:
        client = ShopeeAffiliateClient(gateway, Credentials.from_env())
        for index, keyword in enumerate(args.keyword, 1):
            records = client.search(keyword, max_pages=args.max_pages)
            lines.extend(json.dumps(record, ensure_ascii=False) + "\n" for record in records)
            total += len(records)
            print(f"keyword {index}/{len(args.keyword)}: {len(records)} records")
    except CrawlRefusal as refusal:
        print(f"refused: {type(refusal).__name__} {refusal.reason} (output file left unchanged)")
        return 2
    finally:
        if raw_store is not None and raw_store.entries:
            try:
                raw_store.write_manifests()
                print(f"raw copies kept: {len(raw_store.entries)}")
            except StorageError:
                print("raw manifest not written: StorageError")
    # Write the whole watchlist at once, so a refused run never truncates an earlier file.
    fd, tmp = tempfile.mkstemp(dir=args.out.parent, prefix=f".{args.out.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write("".join(lines))
        os.replace(tmp, args.out)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    print(f"done: {total} records")
    return 0


if __name__ == "__main__":
    sys.exit(main())
