-- Gold mart: Thai pay × growth per industry from the NSO Labour Force Survey, for the /thai-pay-growth/ page of
-- the jobs BI site (docs/specs/jobs-thai-pay-growth.md). The window ends on the newest employment quarter:
--   employed_k_4q, employed_k_prev_4q  employed persons (thousand, all regions), mean of the last 4 quarters and
--                                      of the 4 before; quarters_4q, quarters_prev_4q count the quarters present
--   wage_baht, wage_year, wage_quarter national average monthly wage of the newest quarter with national rows
--                                      for at least 5 industries (2025 Q1-2026 Q2 have national rows only for
--                                      the total, and regional rows do not add up to the national ones)
-- Growth and the floors are left to the page.

with nso as (
    select * from {{ ref('stg_nso_lfs_industry') }}
),

latest as (
    select max(quarter_index) as last_q
    from nso
    where measure = 'employed_k'
),

quarter_regions as (
    -- The regions the survey reports in a quarter, figure or not (the set changed in 2025: Central and Southern
    -- were split).
    select quarter_index, count(distinct region) as regions
    from nso
    where measure = 'employed_k'
    group by quarter_index
),

industries as (
    select distinct industry from nso where measure = 'employed_k' and industry <> 'ไม่ทราบ'
),

employment as (
    -- An industry's quarter counts only when every region of that quarter has a figure; a partial sum would
    -- read as a fall in employment.
    select
        n.industry,
        n.quarter_index,
        sum(n.value) as employed_k
    from nso as n
    join quarter_regions as q using (quarter_index)
    where n.measure = 'employed_k' and n.value is not null
    group by n.industry, n.quarter_index, q.regions
    having count(distinct n.region) = q.regions
),

wages as (
    select industry, quarter_index, avg(value) as wage_baht  -- one national row per quarter; avg guards repeats
    from nso
    where measure = 'wage_baht' and value is not null
    group by industry, quarter_index
),

wage_quarter as (
    select max(quarter_index) as wage_q
    from (select quarter_index from wages group by quarter_index having count(*) >= 5)
),

employment_windows as (
    select
        e.industry,
        sum(e.employed_k) filter (where e.quarter_index > l.last_q - 4) as sum_4q,
        sum(e.employed_k) filter (where e.quarter_index <= l.last_q - 4) as sum_prev_4q,
        count(*) filter (where e.quarter_index > l.last_q - 4) as quarters_4q,
        count(*) filter (where e.quarter_index <= l.last_q - 4) as quarters_prev_4q
    from employment as e
    cross join latest as l
    where e.quarter_index > l.last_q - 8
    group by e.industry
)

-- Every industry is kept, with null means where it has no complete quarter in a window.
select
    (select (last_q // 4) from latest) as as_of_year,
    (select (last_q % 4) + 1 from latest) as as_of_quarter,
    i.industry,
    cast(round(w.sum_4q / nullif(w.quarters_4q, 0), 2) as double) as employed_k_4q,
    cast(round(w.sum_prev_4q / nullif(w.quarters_prev_4q, 0), 2) as double) as employed_k_prev_4q,
    coalesce(w.quarters_4q, 0) as quarters_4q,
    coalesce(w.quarters_prev_4q, 0) as quarters_prev_4q,
    cast((select wg.wage_baht from wages as wg
          where wg.industry = i.industry and wg.quarter_index = wq.wage_q) as double) as wage_baht,
    (select wage_q // 4 from wage_quarter) as wage_year,
    (select wage_q % 4 + 1 from wage_quarter) as wage_quarter
from industries as i
left join employment_windows as w using (industry)
cross join wage_quarter as wq
where (select last_q from latest) is not null
order by i.industry
