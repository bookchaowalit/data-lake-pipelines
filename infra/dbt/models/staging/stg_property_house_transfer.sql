-- Staging view: NHIC housing figures by Buddhist-era year, province and housing type (docs/specs/property-marts.md).
-- property_marts.py passes one normalised UTF-8 CSV of the non-blank API items. measure is 'transfers'
-- (ข้อมูลโอนกรรมสิทธิ์) or 'new_registered' (ที่อยู่อาศัยสร้างเสร็จจดทะเบียนใหม่); a unit of '-' is missing.

{%- set transfer_csv = var("prop_transfer_csv", "") -%}
{% if not transfer_csv and execute and flags.WHICH in ("build", "run") %}
    {{ exceptions.raise_compiler_error(
        "stg_property_house_transfer needs --vars '{prop_transfer_csv: ...}'; run infra/scripts/data_lake/property_marts.py"
    ) }}
{% endif %}

with raw as (
    select *
    from read_csv(
        '{{ transfer_csv or "prop_transfer_csv-unset.csv" }}', header = true, delim = ',', quote = '"',
        columns = {'year': 'VARCHAR', 'province': 'VARCHAR', 'dataset_type': 'VARCHAR', 'house_type': 'VARCHAR',
                   'units': 'VARCHAR'}
    )
)

select
    try_cast(trim(year) as integer) as year_be,
    trim(province) as province,
    case trim(dataset_type)
        when 'ข้อมูลโอนกรรมสิทธิ์' then 'transfers'
        when 'ที่อยู่อาศัยสร้างเสร็จจดทะเบียนใหม่' then 'new_registered'
    end as measure,
    trim(house_type) as house_type,
    try_cast(replace(trim(units), ',', '') as bigint) as units
from raw
where try_cast(trim(year) as integer) is not null
