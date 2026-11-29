-- Staging view: one row per job posting with its role family and level, read from the title (lower case).
-- Shared by jobs_salary_bands and jobs_pay_growth, so the two never disagree on a family.
--
-- role_family, first match wins. Named roles come first; technology words only decide when no role is named
-- ("Full Stack Engineer, LLM Applications" is full stack):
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

with titles as (
    select record_id, lower(coalesce(title, '')) as title
    from {{ ref('stg_job_postings') }}
)

select
    record_id,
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
    end as level
from titles
