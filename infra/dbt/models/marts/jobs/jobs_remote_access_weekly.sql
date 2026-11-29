-- Gold mart: per ISO week (Monday start) and access class, how many postings and their advertised
-- annual USD salary. Feeds the weekly Thai report (infra/scripts/data_lake/jobs_weekly_report.py).
-- Access class and salary rules: stg_job_postings_access.

select
    posted_week,
    access,
    count(distinct record_id) as postings,
    count(salary_usd) as with_salary,
    round(quantile_cont(salary_usd, 0.25)) as salary_p25,
    round(quantile_cont(salary_usd, 0.5)) as salary_p50,
    round(quantile_cont(salary_usd, 0.75)) as salary_p75
from {{ ref('stg_job_postings_access') }}
group by 1, 2
order by 1, 2
