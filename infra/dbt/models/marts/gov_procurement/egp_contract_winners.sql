-- One row per (project, contract, winner). A tax id appears only for a juristic winner
-- (docs/specs/gov-procurement.md, Privacy). Several masked individuals on one contract share
-- the name บุคคลธรรมดา, so lines are summed into one row (`contract_lines` keeps the count).
with exploded as (
    select
        project_id,
        dept_name,
        fiscal_year,
        unnest(from_json(contracts_json, '[{"winner_tin": "VARCHAR", "winner_name": "VARCHAR",
            "winner_is_juristic": "BOOLEAN", "contract_no": "VARCHAR", "contract_date_iso": "VARCHAR",
            "contract_finish_date_iso": "VARCHAR", "price_agree": "DOUBLE", "status": "VARCHAR"}]')) as c
    from {{ ref('stg_egp_contracts') }}
),

lines as (
    select
        project_id,
        dept_name,
        fiscal_year,
        coalesce(c.contract_no, '') as contract_no,
        coalesce(c.winner_name, '') as winner_name,
        coalesce(c.winner_is_juristic, false) as is_juristic,
        case when coalesce(c.winner_is_juristic, false) then c.winner_tin end as winner_tin,
        c.price_agree,
        try_cast(c.contract_date_iso as date) as contract_date,
        try_cast(c.contract_finish_date_iso as date) as contract_finish_date,
        c.status
    from exploded
)

select
    project_id,
    contract_no,
    winner_name,
    bool_and(is_juristic) as is_juristic,
    case when bool_and(is_juristic) then min(winner_tin) end as winner_tin,
    sum(cast(price_agree as decimal(18, 2))) as price_agree,
    count(*) as contract_lines,
    min(contract_date) as contract_date,
    max(contract_finish_date) as contract_finish_date,
    min(status) as status,
    min(dept_name) as dept_name,
    min(fiscal_year) as fiscal_year
from lines
group by project_id, contract_no, winner_name
