-- Staging model: the e-GP Silver snapshot, typed for the gov-procurement marts
-- (docs/specs/gov-procurement.md, Silver and Gold). gov_procurement_marts.py names exactly one
-- Silver part (`egp_silver_part`) and one first-seen part (`egp_first_seen_part`: one row per
-- project id with the earliest Bronze received_at). Only valid rows are read; Bronze is already
-- privacy-masked.

{%- set silver_part = var("egp_silver_part", "") -%}
{%- set first_seen_part = var("egp_first_seen_part", "") -%}
{% if (not silver_part or not first_seen_part) and execute and flags.WHICH in ("build", "run") %}
    {{ exceptions.raise_compiler_error(
        "stg_egp_contracts needs --vars '{egp_silver_part: ..., egp_first_seen_part: ...}'; "
        "run infra/scripts/data_lake/gov_procurement_marts.py instead of a bare dbt build"
    ) }}
{% endif %}

with source as (
    select *
    from read_parquet('{{ silver_part or "egp_silver_part-unset.parquet" }}')
    where quality_status = 'valid'
),

deduped as (
    select *
    from source
    qualify row_number() over (partition by source_record_id order by received_at desc) = 1
),

first_seen as (
    select id, first_seen_at
    from read_parquet('{{ first_seen_part or "egp_first_seen_part-unset.parquet" }}')
),

baseline as (
    select min(first_seen_at) as baseline_at from first_seen
)

select
    d.source_record_id as project_id,
    d.project_name,
    d.project_type_name,
    d.dept_name,
    d.dept_sub_name,
    d.purchase_method_group_name,
    d.purchase_method_name,
    d.province,
    d.district,
    d.subdistrict,
    d.project_status,
    try_cast(d.fiscal_year as integer) as fiscal_year,
    try_cast(d.announce_date as date) as announce_date,
    try_cast(d.transaction_date as date) as transaction_date,
    try_cast(d.project_money as double) as project_money,
    try_cast(d.price_build as double) as price_build,
    try_cast(d.sum_price_agree as double) as sum_price_agree,
    try_cast(d.lat as double) as lat,
    try_cast(d.lon as double) as lon,
    d.contracts_json,
    d.keywords_json,
    f.first_seen_at,
    f.first_seen_at = b.baseline_at as is_baseline,
    d.silver_run_id
from deduped as d
left join first_seen as f on f.id = d.source_record_id
cross join baseline as b
