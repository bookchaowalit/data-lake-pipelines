-- Treasury construction appraisal per building type and province, baht per sqm, for pricing houses and townhouses
-- (land is priced separately).
select
    province_code,
    province,
    building_type_id,
    building_type,
    price_per_sqm
from {{ ref('stg_property_building_valuation') }}
