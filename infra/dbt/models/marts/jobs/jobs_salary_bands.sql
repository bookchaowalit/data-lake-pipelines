-- Gold mart: advertised annual USD salary bands per role family and level over the 56 dates ending on the newest
-- capture date (as jobs_company_hiring). A reference for rates, not what jobs open to Thailand pay: almost every
-- posting with a salary is limited to another country, mostly the US (docs/specs/jobs-salary-bands.md).
--
-- role_family, from the title (lower case), first match wins:
--   ai/ml          machine learning, ml engineer, ai engineer, llm
--   data engineer  data engineer, analytics engineer
--   data science   data scientist, data analyst
--   devops/platform devops, sre, site reliability, platform engineer, infrastructure
--   security       security
--   full stack     full stack / full-stack / fullstack
--   backend        backend / back end / back-end
--   frontend       frontend / front end / front-end, then (only when no role above is named) react
--   software engineer  any other title with engineer or developer
--   other          anything else
-- level: senior+ (senior, sr, staff, lead, principal), junior (junior, jr, entry, intern), else mid.
-- Salary rules: stg_job_postings_access. Every group is kept (the report shows bands only from 10 salaries, but its
-- totals count every salaried posting). us_based counts postings whose location names the United States, so the
-- report calls the bands "US" only when they are.

with as_of as (
    select cast(max(seen_at) as date) as as_of_date
    from {{ ref('stg_job_postings') }}
),

salaried as (
    select
        lower(p.title) as title,
        regexp_matches(lower(coalesce(p.location, '')), '(united states|\busa\b|\bu\.s\.|\bus\b)') as us_based,
        a.access,
        a.salary_usd
    from {{ ref('stg_job_postings_access') }} as a
    join {{ ref('stg_job_postings') }} as p using (record_id)
    cross join as_of
    where a.salary_usd is not null
      and p.posted_date > as_of.as_of_date - 56
      and p.posted_date <= as_of.as_of_date
),

classified as (
    select
        case
            when regexp_matches(title, '\b(machine learning|ml engineer|ai engineer|llm)') then 'ai/ml'
            when regexp_matches(title, '\b(data engineer|analytics engineer)') then 'data engineer'
            when regexp_matches(title, '\b(data scientist|data analyst)') then 'data science'
            when regexp_matches(title, '\b(devops|sre|site reliability|platform engineer|infrastructure)')
                then 'devops/platform'
            when regexp_matches(title, '\bsecurity\b') then 'security'
            -- A named role wins over a technology: "Full Stack Engineer (React/Node.js)" is full stack.
            when regexp_matches(title, '\bfull[ -]?stack') then 'full stack'
            when regexp_matches(title, '\bback[ -]?end') then 'backend'
            when regexp_matches(title, '\bfront[ -]?end') then 'frontend'
            when regexp_matches(title, '\breact\b') then 'frontend'
            when regexp_matches(title, '\b(engineer|developer)') then 'software engineer'
            else 'other'
        end as role_family,
        case
            when regexp_matches(title, '\b(senior|sr|staff|lead|principal)\b') then 'senior+'
            when regexp_matches(title, '\b(junior|jr|entry|intern)\b') then 'junior'
            else 'mid'
        end as level,
        access,
        us_based,
        salary_usd
    from salaried
)

select
    (select as_of_date from as_of) as as_of_date,
    role_family,
    level,
    count(*) as with_salary,
    count(*) filter (where access in ('thailand', 'apac', 'worldwide')) as open_to_thailand,
    count(*) filter (where us_based) as us_based,
    round(quantile_cont(salary_usd, 0.25)) as salary_p25,
    round(quantile_cont(salary_usd, 0.5)) as salary_p50,
    round(quantile_cont(salary_usd, 0.75)) as salary_p75
from classified
group by role_family, level
order by role_family, level
