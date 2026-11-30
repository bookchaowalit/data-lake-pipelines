-- One row per condo project with its Treasury appraisal (baht per sqm). Residential prices cover living units only;
-- commercial_price_median covers commercial units. Min and max keep the exact decimal; medians are rounded to whole
-- baht.
-- Name, province and district must agree across a project's rows (the quality test fails the build otherwise), so
-- min() never has to choose. The source sometimes gives one row another subdistrict (2026-11-30: 1 project, 1 of
-- 18 rows), so the subdistrict is the named one most rows carry, ties broken by name: the same answer on every run.
with rows as (
    select * from {{ ref('stg_property_condo_valuation') }}
),

subdistricts as (
    select
        condo_id,
        subdistrict,
        -- a named subdistrict before a missing one, then the one most rows carry, then by name
        row_number() over (partition by condo_id order by subdistrict is null, count(*) desc, subdistrict) as rank
    from rows
    group by condo_id, subdistrict
)

select
    r.condo_id,
    min(r.condo_name) as condo_name,
    min(r.province) as province,
    min(r.district) as district,
    min(s.subdistrict) as subdistrict,
    -- NULL, not 0, when no row names a building (the source often writes "NULL")
    nullif(count(distinct r.building), 0) as buildings,
    count(*) filter (where r.is_residential) as residential_rows,
    bool_or(r.is_resort) as has_resort_units,
    min(r.price_per_sqm) filter (where r.is_residential) as residential_price_min,
    cast(round(median(cast(r.price_per_sqm as double)) filter (where r.is_residential)) as bigint)
        as residential_price_median,
    max(r.price_per_sqm) filter (where r.is_residential) as residential_price_max,
    cast(round(median(cast(r.price_per_sqm as double)) filter (where contains(r.use_category, 'พาณิชย'))) as bigint)
        as commercial_price_median
from rows as r
inner join subdistricts as s on s.condo_id = r.condo_id and s.rank = 1
group by r.condo_id
