---
title: "SPEC — Property marts: Treasury appraisal and NHIC transfers in Gold"
status: approved
created: 2026-11-30
owner: bookchaowalit
related: [property-gov.md, gov-procurement.md]
---

# SPEC — Property marts

The owner asked on 2026-11-30 for tables the condo and house agency can price a listing against. They are
built from the official datasets that `property-gov.md` lands in Bronze. They hold public figures about
properties only: no person, no contact.

## Marts (Gold, `gold/domain=property/dataset=<mart>/schema_version=1/part-<gold_run_id>.parquet`)

| Mart | Grain | Rows on 2026-11-30 |
|---|---|---|
| `property_condo_projects` | one condo project (Treasury `CONDO_ID`) | 7,906 |
| `property_condo_by_district` | province × district | 175 |
| `property_building_cost` | province × building type | 5,313 |
| `property_house_transfers` | Buddhist-era year × province × housing type | 847 |

- **`property_condo_projects`**: name, province, district, subdistrict, number of buildings (NULL
  when no row names one),
  residential rows, `has_resort_units`, and the residential appraisal per sqm (min, median, max). Min
  and max keep the exact decimal, and only medians are rounded. It
  also has `commercial_price_median` for commercial units. A residential row has a use category that
  contains "พักอาศัย" and not "พาณิชย". Balcony-only rows, parking rows and commercial rows are left out
  of the residential prices. Medians are rounded to whole baht. 107 projects have no residential price,
  because they are commercial only. Name, province and district must agree across a project's rows. The
  subdistrict is the one most rows carry (ties broken by name): one project on 2026-11-30 gave one of
  its 18 rows another subdistrict. The Treasury file writes the text "NULL" for missing values (building
  17,828 rows, subdistrict 3,165, floor 22 on 2026-11-30); staging reads it, and empty names, as NULL,
  and a named subdistrict wins over a missing one.
- **`property_condo_by_district`**: the 25th, 50th and 75th percentile and the maximum of the project
  medians in a district. Each project counts once, however many floors it has. Projects without a
  residential price are left out.
- **`property_building_cost`**: the Treasury construction appraisal per sqm (exact decimal) by building
  type and province, for pricing a house or townhouse. The land is priced separately.
- **`property_house_transfers`**: `transfers` (ownership transfers) and `new_registered` (newly
  registered completed homes) per year (`year_be`, `year_ce`), province and housing type. A source
  value of `-` is null, not zero; a 0 (string or JSON number) stays 0.

Example (Bangkok, 2566–2569 appraisal round): the highest district medians are Pathum Wan at 111,900
baht/sqm (65 projects), Bang Rak at 100,550 and Ratchathewi at 100,200.

## Run

`infra/scripts/data_lake/property_marts.py` runs right after `property_gov.py` in `property-gov-run.sh`
(a `--data-lake-uri` given to the wrapper goes to both steps, and neither script accepts an abbreviation of it;
collector flags such as `--force` do not go to the marts). The marts run only after a real collector run, one
that printed status `ok` or `degraded`: `--help` or a CLI error publishes nothing.
(homelab, daily 05:40 Asia/Bangkok). It also runs when the capture was degraded, because the marts use
the newest good copy of each dataset.

1. It reads each dataset's newest check (`control/state/source=property-gov/...`) and fetches the
   Bronze copy. The SHA-256 must match the check. A dataset that never landed stops the run before
   dbt.
2. It normalises each copy to a small UTF-8 CSV with only the columns the models read
   (`NORMALISE_VERSION`): TIS-620 is decoded, the CSV is parsed strictly, and the blank NHIC padding
   rows are dropped.
3. It runs `dbt build --select +path:models/marts/property` in a scratch DuckDB file, with the three
   CSVs as vars (`prop_condo_csv`, `prop_building_csv`, `prop_transfer_csv`). The schema tests and
   `tests/property_marts_quality.sql` must pass: prices are positive and ordered (commercial medians
   too), the district spread is ordered, and counts are not negative. A source change the marts cannot
   read also fails the build, so the last good pointer stays current: an unknown NHIC `dataset_type`,
   two different figures for one NHIC key (equal repeats are fine), a condo project whose rows
   disagree on name, province or district, a Treasury row without its id or price, or an NHIC year
   that is not four digits or a unit that is neither `-` nor a whole number. Staging never drops these
   rows silently.
4. It exports each mart in a fixed row order to Parquet (zstd) and writes it write-once to Gold, then
   writes one Gold manifest (`marts_version`, the column meanings readers check; inputs with `key`, the
   field the lake audit follows, plus SHA-256, licence and the source file's `resource_modified`, mart keys and rows, dbt statuses,
   licence attribution, `privacy_class: public`) and one publish pointer under
   `control/pointers/gold/source=property-gov/domain=property/`.

`gold_run_id` hashes the input SHA-256s, the normaliser version, every model file and the writer
versions. A replay over unchanged inputs writes nothing new and reuses the newest pointer.
`read_gold(store, mart)` returns a mart's Parquet bytes from the newest pointer.

Output: one JSON line with mart row counts and keys. Exit 0 on success, 1 on any failure (only the
error class is printed), 2 without a lake URI.

## Next

- A pricing page or API for the agency (for example appraisal ± district spread for a project), reading
  `property_condo_projects` and `property_condo_by_district`.
- Add the BOT housing price index and the DOL condo registrations once they land (`property-gov.md`).

## Tests

`infra/tests/data_lake/property_marts_test.py` runs dbt on DuckDB with fixture Bronze copies, with no
network. It checks the residential versus commercial and balcony rules, the min, median and max, the
district median of project medians, resort units, a commercial-only project, `-` as null, year_ce,
replay writing nothing, the manifest inputs and licence, a missing Bronze copy, and a tampered copy.
