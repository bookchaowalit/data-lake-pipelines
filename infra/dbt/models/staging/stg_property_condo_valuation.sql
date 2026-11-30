-- Staging view: Treasury Department condo appraisal, one row per project, building, floor label and use
-- (docs/specs/property-marts.md). property_marts.py passes one normalised UTF-8 CSV built from the newest Bronze copy
-- (source property-gov, dataset treasury-condo-valuation). Price is baht per square metre.
-- is_residential: a living unit ("พักอาศัย"), not a commercial unit ("พาณิชย") and not a balcony-only or
-- parking row. is_resort: a holiday unit ("ตากอากาศ").

{%- set condo_csv = var("prop_condo_csv", "") -%}
{% if not condo_csv and execute and flags.WHICH in ("build", "run") %}
    {{ exceptions.raise_compiler_error(
        "stg_property_condo_valuation needs --vars '{prop_condo_csv: ...}'; run infra/scripts/data_lake/property_marts.py"
    ) }}
{% endif %}

with raw as (
    select *
    from read_csv(
        '{{ condo_csv or "prop_condo_csv-unset.csv" }}', header = true, delim = ',', quote = '"',
        columns = {'condo_id': 'VARCHAR', 'condo_name': 'VARCHAR', 'building': 'VARCHAR', 'province': 'VARCHAR',
                   'district': 'VARCHAR', 'subdistrict': 'VARCHAR', 'floor_label': 'VARCHAR',
                   'use_category': 'VARCHAR', 'price_per_sqm': 'VARCHAR'}
    )
)

-- The Treasury file writes the text "NULL" for a missing value (2026-11-30: building 17,828 rows, subdistrict 3,165,
-- floor 22) and leaves some names empty: both read as NULL here.
select
    trim(condo_id) as condo_id,
    nullif(nullif(trim(condo_name), ''), 'NULL') as condo_name,
    nullif(nullif(trim(building), ''), 'NULL') as building,
    trim(province) as province,
    trim(district) as district,
    nullif(nullif(trim(subdistrict), ''), 'NULL') as subdistrict,
    nullif(nullif(trim(floor_label), ''), 'NULL') as floor_label,
    trim(use_category) as use_category,
    contains(use_category, 'พักอาศัย') and not contains(use_category, 'พาณิชย') as is_residential,
    contains(use_category, 'ตากอากาศ') as is_resort,
    try_cast(replace(trim(price_per_sqm), ',', '') as decimal(18, 2)) as price_per_sqm
-- No row is dropped: a row without a CONDO_ID fails the quality test, so a project never silently loses prices.
from raw
