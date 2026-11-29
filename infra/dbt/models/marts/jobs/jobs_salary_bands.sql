-- Gold mart: advertised annual USD salary bands per role family and level over the 56 dates ending on the newest
-- capture date (as jobs_company_hiring). A reference for rates, not what jobs open to Thailand pay: almost every
-- posting with a salary is limited to another country, mostly the US (docs/specs/jobs-salary-bands.md).
--
-- role_family and level: stg_job_postings_role (from the title).
-- Salary rules: stg_job_postings_access. Every group is kept (the report shows bands only from 10 salaries, but its
-- totals count every salaried posting). us_based counts postings whose location names the United States, so the
-- report calls the bands "US" only when they are.

with as_of as (
    select cast(max(seen_at) as date) as as_of_date
    from {{ ref('stg_job_postings') }}
),

salaried as (
    select
        r.role_family,
        r.level,
        -- A location item names the US as a place: not an exclusion ("Worldwide (excluding US)") and not a time
        -- zone or hours requirement ("US Eastern Time hours").
        len(list_filter(
            regexp_split_to_array(lower(coalesce(p.location, '')), '[,;/|]'),
            lambda x: regexp_matches(x, '(united states|\busa\b|\bu\.s\.|\bus\b)')
                and not regexp_matches(x, '\b(exclud\w*|except|outside|not|no|without|time|timezone|zone|hours|tz|est|pst|cst)\b')
        )) > 0 as us_based,
        a.access,
        a.salary_usd
    from {{ ref('stg_job_postings_access') }} as a
    join {{ ref('stg_job_postings') }} as p using (record_id)
    join {{ ref('stg_job_postings_role') }} as r using (record_id)
    cross join as_of
    where a.salary_usd is not null
      and p.posted_date > as_of.as_of_date - 56
      and p.posted_date <= as_of.as_of_date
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
from salaried
group by role_family, level
order by role_family, level
