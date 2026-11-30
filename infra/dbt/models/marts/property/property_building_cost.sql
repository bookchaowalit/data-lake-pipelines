-- Treasury construction appraisal per building type and province, baht per sqm, for pricing houses and townhouses
-- (land is priced separately).
select
    province_code,
    province,
    building_type_id,
    building_type,
    cast(price_per_sqm as bigint) as price_per_sqm
from {{ ref('stg_property_building_valuation') }}
where price_per_sqm is not null
