-- Condo appraisal per district: the spread of project medians (each project counts once, however many floors it
-- has), for pricing a listing against its district. Projects without a residential price are left out.
with projects as (
    select province, district, residential_price_median as price
    from {{ ref('property_condo_projects') }}
    where residential_price_median is not null
)

select
    province,
    district,
    count(*) as projects,
    cast(round(quantile_cont(cast(price as double), 0.25)) as bigint) as price_p25,
    cast(round(quantile_cont(cast(price as double), 0.5)) as bigint) as price_median,
    cast(round(quantile_cont(cast(price as double), 0.75)) as bigint) as price_p75,
    max(price) as price_max
from projects
group by province, district
