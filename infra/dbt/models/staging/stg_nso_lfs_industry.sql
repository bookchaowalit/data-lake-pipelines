-- Staging view: NSO Labour Force Survey rows by industry and quarter, one row per (measure, year, quarter, region,
-- industry) (docs/specs/jobs-thai-pay-growth.md). jobs_marts.py passes two normalised local CSVs:
--   nso_employment_csv  OS_02_0002_05   employed persons, thousand, by region
--   nso_wages_csv       LFS_02_20545_18 average monthly wage of employees, baht; only the national rows are kept
-- Names are trimmed and "อื่น ๆ" written "อื่นๆ"; a wage name the NSO cut short takes the full employment name
-- that starts with it. "ไม่ทราบ" (unknown) rows stay; the mart drops them after counting regions. One row per key (repeats averaged); a 0 wage is missing.

{%- set employment_csv = var("nso_employment_csv", "") -%}
{%- set wages_csv = var("nso_wages_csv", "") -%}
{% if (not employment_csv or not wages_csv) and execute and flags.WHICH in ("build", "run") %}
    {{ exceptions.raise_compiler_error(
        "stg_nso_lfs_industry needs --vars '{nso_employment_csv: ..., nso_wages_csv: ...}'; "
        "run infra/scripts/data_lake/jobs_marts.py instead of a bare dbt build"
    ) }}
{% endif %}

with employment_raw as (
    select *
    from read_csv(
        '{{ employment_csv or "nso_employment_csv-unset.csv" }}', header = true, delim = ',', quote = '"',
        columns = {'year': 'VARCHAR', 'quarter': 'VARCHAR', 'region': 'VARCHAR', 'industry': 'VARCHAR',
                   'value': 'VARCHAR'}
    )
),

wages_raw as (
    select *
    from read_csv(
        '{{ wages_csv or "nso_wages_csv-unset.csv" }}', header = true, delim = ',', quote = '"',
        columns = {'year': 'VARCHAR', 'quarter': 'VARCHAR', 'region': 'VARCHAR', 'industry': 'VARCHAR',
                   'value': 'VARCHAR'}
    )
),

cleaned as (
    select
        'employed_k' as measure,
        try_cast(year as integer) as year_be,
        try_cast(regexp_extract(trim(quarter), '^ไตรมาส(ที่)?\s*([1-4])$', 2) as integer) as quarter,
        trim(region) as region,
        replace(trim(industry), 'อื่น ๆ', 'อื่นๆ') as industry_raw,
        try_cast(value as decimal(18, 2)) as value
    from employment_raw
    union all
    select
        'wage_baht',
        try_cast(year as integer),
        try_cast(regexp_extract(trim(quarter), '^ไตรมาส(ที่)?\s*([1-4])$', 2) as integer),
        trim(region),
        replace(trim(industry), 'อื่น ๆ', 'อื่นๆ'),
        try_cast(value as decimal(18, 2))
    from wages_raw
    where trim(region) in ('ทั่วประเทศ', 'ทั่วราชอาณาจักร')
),

names as (
    select distinct industry_raw as industry
    from cleaned
    where measure = 'employed_k' and industry_raw <> 'ไม่ทราบ'
),

matched as (
    select
        c.measure, c.year_be, c.quarter, c.region, c.value,
        -- the exact name, else the shortest full name that starts with the cut one; "ไม่ทราบ" stays as it is
        -- (the mart counts its regions, then leaves it out)
        case when c.industry_raw = 'ไม่ทราบ' then c.industry_raw else
            (select n.industry from names as n
             where n.industry = c.industry_raw or starts_with(n.industry, c.industry_raw)
             order by n.industry <> c.industry_raw, length(n.industry) limit 1)
        end as industry
    from cleaned as c
    where c.year_be is not null and c.quarter is not null
)

-- One row per key: a repeated row (or two spellings that normalise to one name) is averaged, never added twice.
-- A wage of 0 is not a figure the survey reports for employees: it is read as missing. Rows with no figure stay
-- (value null): the mart learns from them which regions a quarter has. Values are exact decimals, so every run
-- sums them to the same bytes whatever the thread count.
select
    measure, year_be, quarter, year_be * 4 + quarter - 1 as quarter_index, region, industry,
    cast(round(avg(case when measure = 'wage_baht' and value = 0 then null else value end), 2) as decimal(18, 2))
        as value
from matched
where industry is not null
group by measure, year_be, quarter, region, industry
