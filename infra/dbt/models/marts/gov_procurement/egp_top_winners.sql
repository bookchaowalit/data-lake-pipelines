-- Juristic winners per fiscal year (docs/specs/gov-procurement.md, Silver and Gold).
-- Individuals never appear here.
select
    fiscal_year,
    winner_name,
    count(distinct project_id) as projects,
    count(distinct dept_name) as agencies,
    sum(cast(price_agree as decimal(18, 2))) as total_agreed
from {{ ref('egp_contract_winners') }}
where is_juristic
group by 1, 2
