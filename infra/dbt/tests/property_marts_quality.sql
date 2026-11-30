-- Property marts quality (docs/specs/property-marts.md): a returned row is a failure.
-- Prices are positive and ordered; every district has at least one project; counts are not negative. A source
-- change the marts cannot read (an unknown NHIC dataset_type, two different figures for one key, a condo project
-- whose rows disagree on name, province or district) fails the build, so the last good Gold pointer stays current.
select 'condo price order' as failure, condo_id as subject
from {{ ref('property_condo_projects') }}
where residential_price_min <= 0
   or residential_price_min > residential_price_median
   or residential_price_median > residential_price_max
   or commercial_price_median <= 0
union all
select 'condo project rows disagree', condo_id
from {{ ref('stg_property_condo_valuation') }}
group by condo_id
having count(distinct concat_ws('|', condo_name, province, district)) > 1
union all
select 'unknown nhic dataset_type', coalesce(province, '?') || '/' || coalesce(house_type, '?')
from {{ ref('stg_property_house_transfer') }}
where measure is null
union all
select 'nhic figures disagree', province || '/' || house_type || '/' || measure
from {{ ref('stg_property_house_transfer') }}
where measure is not null
group by year_be, province, house_type, measure
having count(distinct coalesce(cast(units as varchar), 'null')) > 1
union all
select 'district spread', province || '/' || district
from {{ ref('property_condo_by_district') }}
where projects < 1 or price_p25 > price_median or price_median > price_p75 or price_p75 > price_max
union all
select 'building price', province_code || '/' || building_type_id
from {{ ref('property_building_cost') }}
where price_per_sqm <= 0
union all
select 'negative units', province || '/' || house_type
from {{ ref('property_house_transfers') }}
where transfers < 0 or new_registered < 0
