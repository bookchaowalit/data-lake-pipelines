-- Property marts quality (docs/specs/property-marts.md): a returned row is a failure.
-- Prices are positive and ordered; every district has at least one project; counts are not negative.
select 'condo price order' as failure, condo_id as subject
from {{ ref('property_condo_projects') }}
where residential_price_min <= 0
   or residential_price_min > residential_price_median
   or residential_price_median > residential_price_max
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
