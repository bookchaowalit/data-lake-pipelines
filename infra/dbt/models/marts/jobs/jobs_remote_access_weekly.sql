-- Gold mart: per ISO week (Monday start) and access class, how many postings and their advertised
-- annual USD salary. Feeds the weekly Thai report (infra/scripts/data_lake/jobs_weekly_report.py).
--
-- access, from the board's free-text location split into items at commas, semicolons, slashes and "|"
-- (case-insensitive), first match wins:
--   restricted an item excludes (excluding, except, outside, not, no, without: "APAC (no Thailand)") or limits
--              to a place other than Thailand or the whole Asian region ("US residents only", "based in Canada")
--   thailand   an item names Thailand / Bangkok
--   apac       an item is the whole region: APAC, Asia, Asia-Pacific, ASEAN, Southeast Asia (optionally
--              "only"); "East Asia" or a note in brackets ("Asia (Japan)") narrows it and does not count
--   worldwide  an item is anywhere / worldwide / global as a whole ("Anywhere in the World", "Remote,
--              almost anywhere"); "Anywhere in the US" or "Worldwide (US only)" is restricted
--   unknown    no location, or only a bare "Remote" (boards use it for US-only roles too)
--   restricted anything else
-- Salary counts only "$" text read as an annual amount between 20,000 and 600,000 USD: a range ("$92k - $113k",
-- "$90,000 - $110,000") is its midpoint, a single amount ("$175,000.0") itself, with an optional "/yr", "per year",
-- "a year" or "annually"; monthly or hourly figures and other
-- currencies fall outside and are ignored.

with base as (
    select
        record_id,
        cast(date_trunc('week', posted_date) as date) as posted_week,
        list_filter(
            list_transform(regexp_split_to_array(lower(coalesce(location, '')), '[,;/|]'), lambda x: trim(x)),
            lambda x: x <> ''
        ) as places,
        -- one spelling for the parser: lower case ("$100K" = "$100k"), en/em dashes as "-"
        replace(replace(lower(trim(coalesce(salary_text, ''))), '–', '-'), '—', '-') as salary_text
    from {{ ref('stg_job_postings') }}
    where posted_date is not null
),

classified as (
    select
        record_id,
        posted_week,
        case
            -- An item that excludes or limits ("APAC (excluding Thailand)", "Thailand not eligible") never
            -- opens a posting to Thailand: such a posting is restricted.
            when len(list_filter(places, lambda x:
                regexp_matches(x, '\b(exclud\w*|except|outside|not|no|without)\b')
                -- "US residents only", "EU citizens", "based in Canada": limited to somewhere, unless the whole
                -- item is Thailand or the whole Asian region ("Thailand only", "Asia only"); a mention of Bangkok
                -- does not lift a limit elsewhere ("Bangkok time zone (US residents only)").
                or (regexp_matches(x, '\b(only|residents?|citizens?|based)\b')
                    and not regexp_matches(x, '^(thailand|bangkok|ไทย)( only)?$')
                    and x not in ('remote only', 'fully remote only')
                    and not regexp_matches(x, '^(apac|asia|asia[ -]pacific|asean|south[ -]?east asia)( only)?$'))
            )) > 0
                then 'restricted'
            when len(list_filter(places, lambda x: x like '%thailand%' or x like '%bangkok%' or x like '%ไทย%')) > 0
                then 'thailand'
            -- Whole items only: a note in brackets ("Asia (Japan)", "Worldwide (US only)") narrows the region.
            when len(list_filter(places, lambda x: regexp_matches(
                x, '^(apac|asia|asia[ -]pacific|asean|south[ -]?east asia)( only)?$'))) > 0
                then 'apac'
            when len(list_filter(places, lambda x: regexp_matches(
                x, '^(remote[ ,-]*)?(almost )?(anywhere|worldwide|global(ly)?)( in the world)?$'))) > 0
                then 'worldwide'
            when len(list_filter(places, lambda x: x not in ('remote', 'remote only', 'fully remote', '100% remote'))) = 0
                then 'unknown'
            else 'restricted'
        end as access,
        regexp_extract(
            salary_text,
            '^\$\s*([0-9][0-9,]*(\.[0-9]+)?)\s*(k?)\s*(-\s*\$?\s*([0-9][0-9,]*(\.[0-9]+)?)\s*(k?))?\s*(/\s*(yr|year)|per year|a year|annually)?$',
            ['low', 'low_frac', 'low_k', 'range', 'high', 'high_frac', 'high_k']
        ) as parts
    from base
),

amounts as (
    select
        record_id,
        posted_week,
        access,
        case when parts.low <> '' then
            cast(replace(parts.low, ',', '') as double) * case when lower(parts.low_k) = 'k' then 1000 else 1 end
        end as low_usd,
        case when parts.high <> '' then
            cast(replace(parts.high, ',', '') as double) * case when lower(parts.high_k) = 'k' then 1000 else 1 end
        end as high_usd
    from classified
),

annual as (
    select
        record_id,
        posted_week,
        access,
        case
            when coalesce((low_usd + high_usd) / 2, low_usd) between 20000 and 600000
                then coalesce((low_usd + high_usd) / 2, low_usd)
        end as salary_usd
    from amounts
)

select
    posted_week,
    access,
    count(distinct record_id) as postings,
    count(salary_usd) as with_salary,
    round(quantile_cont(salary_usd, 0.25)) as salary_p25,
    round(quantile_cont(salary_usd, 0.5)) as salary_p50,
    round(quantile_cont(salary_usd, 0.75)) as salary_p75
from annual
group by 1, 2
order by 1, 2
