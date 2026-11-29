-- Gold mart: tag demand per ISO week (Monday start), split by whether a posting is open to someone in
-- Thailand. Feeds the monthly skill-gap block of the weekly Thai report (docs/specs/jobs-skill-gap.md).
--
-- access_group: open   = access thailand, apac or worldwide (stg_job_postings_access)
--               closed = restricted or unknown
-- A posting counts once per tag. salary_p50 is the median advertised annual USD salary of the postings
-- with that tag (same rules as jobs_remote_access_weekly), null with fewer than 5 salaries.
-- Every tag of the open group is kept (a few hundred a week), so a 4-week ranking is exact; the much larger
-- closed group keeps its top 100 per week (deterministic cut: postings desc, then tag).

with tagged as (
    select distinct
        record_id,
        posted_week,
        case when access in ('thailand', 'apac', 'worldwide') then 'open' else 'closed' end as access_group,
        lower(trim(tag)) as tag,
        salary_usd
    from {{ ref('stg_job_postings_access') }},
        unnest(tags) as t(tag)
    where trim(tag) <> ''
),

counted as (
    select
        posted_week,
        access_group,
        tag,
        count(distinct record_id) as postings,
        count(salary_usd) as with_salary,
        case when count(salary_usd) >= 5 then round(quantile_cont(salary_usd, 0.5)) end as salary_p50
    from tagged
    group by 1, 2, 3
)

select posted_week, access_group, tag, postings, with_salary, salary_p50
from counted
qualify access_group = 'open'
    or row_number() over (partition by posted_week, access_group order by postings desc, tag) <= 100
order by 1, 2, 4 desc, 3
