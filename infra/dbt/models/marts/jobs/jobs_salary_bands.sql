-- Gold mart: advertised annual USD salary bands per role family and level over the 56 dates ending on the newest
-- capture date (as jobs_company_hiring). A reference for rates, not what jobs open to Thailand pay: almost every
-- posting with a salary is limited to another country, mostly the US (docs/specs/jobs-salary-bands.md).
--
-- role_family, from the title (lower case), first match wins. Named roles come first; technology words only
-- decide when no role is named ("Full Stack Engineer, LLM Applications" is full stack):
--   ai/ml          ml engineer, ai engineer, machine learning engineer, ml / research scientist
--   data engineer  data engineer, analytics engineer
--   data science   data scientist, data analyst
--   devops/platform devops, sre, site reliability, platform engineer, infrastructure
--   security       security
--   full stack     full stack / full-stack / fullstack
--   backend        backend / back end / back-end
--   frontend       frontend / front end / front-end
--   ai/ml          (fallback) machine learning, llm or ai in an engineer / developer / scientist title
--   frontend       (fallback) react
--   software engineer  any other title with engineer or developer, unless it names another field (mechanical,
--                  civil, electrical, real estate, business, sales, ...): those stay in other
--   other          anything else
-- level: senior+ (senior, sr, staff, lead, principal), junior (junior, jr, entry, intern, internship), else mid.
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
    cross join as_of
    where a.salary_usd is not null
      and p.posted_date > as_of.as_of_date - 56
      and p.posted_date <= as_of.as_of_date
),

classified as (
    select
        case
            when regexp_matches(title, '\b(ml engineer|ai engineer|machine learning engineer|ml scientist|research scientist)')
                then 'ai/ml'
            when regexp_matches(title, '\b(data engineer|analytics engineer)') then 'data engineer'
            when regexp_matches(title, '\b(data scientist|data analyst)') then 'data science'
            when regexp_matches(title, '\b(devops|sre|site reliability|platform engineer|infrastructure)')
                then 'devops/platform'
            when regexp_matches(title, '\bsecurity\b') then 'security'
            -- A named role wins over a technology: "Full Stack Engineer (React/Node.js)" is full stack.
            when regexp_matches(title, '\bfull[ -]?stack') then 'full stack'
            when regexp_matches(title, '\bback[ -]?end') then 'backend'
            when regexp_matches(title, '\bfront[ -]?end') then 'frontend'
            when regexp_matches(title, '\b(machine learning|llm|ai)\b')
                and regexp_matches(title, '\b(engineer|developer|scientist)') then 'ai/ml'
            when regexp_matches(title, '\breact\b') then 'frontend'
            -- The boards are fetched by tech keywords, so most "Engineer" titles are software; titles of another
            -- engineering field or a non-software "developer" stay in other.
            when regexp_matches(title, '\b(engineer|developer)')
                and not regexp_matches(title, '\b(mechanical|civil|electrical|chemical|structural|hvac|manufacturing|'
                                              || 'process|mining|petroleum|construction|field service|real estate|'
                                              || 'business|sales|property|land|biomedical|aerospace|industrial)\b')
                then 'software engineer'
            else 'other'
        end as role_family,
        case
            when regexp_matches(title, '\b(senior|sr|staff|lead|principal)\b') then 'senior+'
            when regexp_matches(title, '\b(junior|jr|entry|intern|internship)\b') then 'junior'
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
