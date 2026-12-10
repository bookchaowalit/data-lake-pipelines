#!/usr/bin/env python3
"""Build the four BI sites from the test fixtures into infra/bi/<site>/build (ADR-0007 design floor in CI).

The real sites are built from a Gold snapshot on R2 (credentials, live data). The design floor only
needs representative pages, so CI builds them from the same synthetic snapshots the unit tests use:
no network, no secrets. Usage: design_floor_sites.py <jobs|news|property|sales>
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))
sys.path.insert(0, str(ROOT / "infra" / "tests" / "data_lake"))


def _sales_snapshot(path: Path) -> None:
    import duckdb

    con = duckdb.connect(str(path))
    try:
        con.execute(
            "create table sales_daily_revenue (business_date date, currency varchar, orders bigint, "
            "gross_minor bigint, refunds_booked_minor bigint, net_minor bigint)"
        )
        con.execute(
            "create table fact_sales (sale_date date, occurred_at timestamptz, received_at timestamptz, "
            "currency varchar, gross_minor bigint, net_minor bigint, customer_tier_at_sale varchar, "
            "provider varchar, customer_id varchar, intent_id varchar)"
        )
        con.execute("create table dim_customer (customer_id varchar, tier varchar, is_current boolean)")
        con.execute("create table sales_rejected_events (event_key varchar)")
        con.execute("create table gold_meta as select 'gold-abc' as gold_run_id, date '2026-11-09' as as_of_date, "
                    "timestamptz '2026-11-09 14:05:00+00' as max_received_at")
        con.execute(
            "insert into sales_daily_revenue values (date '2026-11-09', 'THB', 3, 600000, 50000, 550000), "
            "(date '2026-11-08', 'THB', 2, 400000, 0, 400000), (date '2026-11-09', 'USD', 1, 123456, 0, 123456)"
        )
        con.execute(
            "insert into fact_sales values "
            "(date '2026-11-09', timestamptz '2026-11-09 14:08:00+00', timestamptz '2026-11-09 14:05:00+00', "
            "'THB', 200000, 200000, 'vip', 'stripe', 'customer-aaaaaaaa', 'intent-aaaaaaaa'), "
            "(date '2026-11-09', timestamptz '2026-11-09 02:00:00+00', timestamptz '2026-11-09 14:05:00+00', "
            "'USD', 123456, 123456, 'standard', 'stripe', 'customer-bbbbbbbb', 'intent-bbbbbbbb')"
        )
        con.execute("insert into dim_customer values ('customer-aaaaaaaa', 'vip', true), "
                    "('customer-bbbbbbbb', 'standard', true)")
        con.execute("insert into sales_rejected_events values ('rejected-1')")
    finally:
        con.close()


def main() -> int:
    if len(sys.argv) != 2 or sys.argv[1] not in {"jobs", "news", "property", "sales"}:
        print(__doc__)
        return 2
    site = sys.argv[1]
    out = ROOT / "infra" / "bi" / site / "build"
    with tempfile.TemporaryDirectory() as temp:
        database = Path(temp) / f"{site}.duckdb"
        if site == "jobs":
            from data_lake.jobs_bi_site import build_site
            from jobs_bi_site_test import _snapshot

            _snapshot(database)
            result = build_site(database, out)
        elif site == "news":
            from data_lake.news_bi_site import build_site
            from news_bi_test import _snapshot

            _snapshot(database)
            result = build_site(database, out)
        elif site == "property":
            from data_lake.property_bi_site import build_site
            from property_bi_site_test import snapshot

            result = build_site(snapshot(), out)
        else:
            from data_lake.sales_bi_site import build_site

            _sales_snapshot(database)
            result = build_site(database, out)
    print(site, result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
