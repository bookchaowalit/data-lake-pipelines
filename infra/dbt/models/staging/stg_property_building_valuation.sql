-- Staging view: Treasury Department construction appraisal, baht per square metre by building type and province
-- (docs/specs/property-marts.md). property_marts.py passes one normalised UTF-8 CSV from the newest Bronze copy.

{%- set building_csv = var("prop_building_csv", "") -%}
{% if not building_csv and execute and flags.WHICH in ("build", "run") %}
    {{ exceptions.raise_compiler_error(
        "stg_property_building_valuation needs --vars '{prop_building_csv: ...}'; run infra/scripts/data_lake/property_marts.py"
    ) }}
{% endif %}

with raw as (
    select *
    from read_csv(
        '{{ building_csv or "prop_building_csv-unset.csv" }}', header = true, delim = ',', quote = '"',
        columns = {'building_type_id': 'VARCHAR', 'building_type': 'VARCHAR', 'province_code': 'VARCHAR',
                   'province': 'VARCHAR', 'price_per_sqm': 'VARCHAR'}
    )
)

select
    trim(building_type_id) as building_type_id,
    trim(building_type) as building_type,
    trim(province_code) as province_code,
    trim(province) as province,
    try_cast(replace(trim(price_per_sqm), ',', '') as decimal(18, 2)) as price_per_sqm
-- No row is dropped: a row without a building type id or price fails the quality test.
from raw
