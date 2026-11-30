-- NHIC ownership transfers and newly registered completed homes per year, province and housing type. Repeated rows
-- carry the same figure (the quality test fails the build otherwise), so max() only removes duplicates.
select
    year_be,
    year_be - 543 as year_ce,
    province,
    house_type,
    max(units) filter (where measure = 'transfers') as transfers,
    max(units) filter (where measure = 'new_registered') as new_registered
from {{ ref('stg_property_house_transfer') }}
where measure is not null
group by year_be, province, house_type
