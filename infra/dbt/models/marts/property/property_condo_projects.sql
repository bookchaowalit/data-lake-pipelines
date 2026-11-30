-- One row per condo project with its Treasury appraisal (baht per sqm). Residential prices cover living units only;
-- commercial_price_median covers commercial units. Medians are rounded to whole baht.
select
    condo_id,
    any_value(condo_name) as condo_name,
    any_value(province) as province,
    any_value(district) as district,
    any_value(subdistrict) as subdistrict,
    count(distinct building) as buildings,
    count(*) filter (where is_residential) as residential_rows,
    bool_or(is_resort) as has_resort_units,
    cast(min(price_per_sqm) filter (where is_residential) as bigint) as residential_price_min,
    cast(round(median(cast(price_per_sqm as double)) filter (where is_residential)) as bigint)
        as residential_price_median,
    cast(max(price_per_sqm) filter (where is_residential) as bigint) as residential_price_max,
    cast(round(median(cast(price_per_sqm as double)) filter (where contains(use_category, 'พาณิชย'))) as bigint)
        as commercial_price_median
from {{ ref('stg_property_condo_valuation') }}
group by condo_id
