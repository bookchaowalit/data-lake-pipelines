-- e-GP marts must hold the privacy rule and sane money (docs/specs/gov-procurement.md).

select 'tin_on_individual' as rule, project_id as key
from {{ ref('egp_contract_winners') }}
where not is_juristic and winner_tin is not null

union all

select 'negative_money', id
from {{ ref('egp_contracts') }}
where project_money < 0 or price_build < 0 or sum_price_agree < 0

union all

-- Line level, before the winners mart sums lines (a positive line could hide a negative one).
select 'negative_contract_line', project_id
from (
    select project_id, unnest(from_json(contracts_json, '[{"price_agree": "DOUBLE"}]')) as c
    from {{ ref('stg_egp_contracts') }}
)
where c.price_agree < 0

union all

select 'top_winner_individual', winner_name
from {{ ref('egp_top_winners') }}
where winner_name = 'บุคคลธรรมดา'
