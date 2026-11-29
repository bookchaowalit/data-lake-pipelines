-- Gold mart: pay × growth per role family (every level), for the quadrant page of the jobs BI site
-- (docs/specs/jobs-pay-growth.md). Windows end on the newest capture date (as jobs_salary_bands):
--   postings_28d          postings dated in the 28 days ending on that date
--   postings_prev_28d     postings in the 28 days before those
--   open_to_thailand_28d  postings_28d open to Thailand (access thailand, apac or worldwide)
--   with_salary, salary_p50  salaried postings over the 56 days and their median annual USD
-- Role rules: stg_job_postings_role; access and salary rules: stg_job_postings_access. Growth is left to the
-- page, which applies its own floors. Every family with a posting in the 56 days is kept.

with as_of as (
    select cast(max(seen_at) as date) as as_of_date
    from {{ ref('stg_job_postings') }}
),

recent as (
    select
        r.role_family,
        p.posted_date > as_of.as_of_date - 28 as in_last_28d,
        a.access,
        a.salary_usd
    from {{ ref('stg_job_postings') }} as p
    join {{ ref('stg_job_postings_role') }} as r using (record_id)
    join {{ ref('stg_job_postings_access') }} as a using (record_id)
    cross join as_of
    where p.posted_date > as_of.as_of_date - 56
      and p.posted_date <= as_of.as_of_date
)

select
    (select as_of_date from as_of) as as_of_date,
    role_family,
    count(*) filter (where in_last_28d) as postings_28d,
    count(*) filter (where not in_last_28d) as postings_prev_28d,
    count(*) filter (where in_last_28d and access in ('thailand', 'apac', 'worldwide')) as open_to_thailand_28d,
    count(salary_usd) as with_salary,
    round(quantile_cont(salary_usd, 0.5)) as salary_p50
from recent
group by role_family
order by role_family
