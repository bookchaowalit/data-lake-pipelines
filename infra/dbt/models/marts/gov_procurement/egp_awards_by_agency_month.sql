-- Contracts per transaction month and agency (docs/specs/gov-procurement.md, Silver and Gold).
select
    cast(date_trunc('month', transaction_date) as date) as month,
    dept_name,
    count(*) as contracts,
    -- DECIMAL sums are exact, so a replay exports the same bytes (double sums vary with threads).
    sum(cast(project_money as decimal(18, 2))) as total_project_money,
    sum(cast(sum_price_agree as decimal(18, 2))) as total_agreed
from {{ ref('stg_egp_contracts') }}
where transaction_date is not null
group by 1, 2
