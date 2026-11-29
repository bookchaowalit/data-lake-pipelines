-- One row per e-GP project (docs/specs/gov-procurement.md, Silver and Gold).
select
    project_id as id,
    project_name,
    project_type_name,
    dept_name,
    dept_sub_name,
    purchase_method_group_name,
    purchase_method_name,
    province,
    district,
    project_status,
    fiscal_year,
    announce_date,
    transaction_date,
    project_money,
    price_build,
    sum_price_agree,
    case
        when price_build > 0 and sum_price_agree is not null then 1 - sum_price_agree / price_build
    end as savings_pct,
    array_to_string(list_sort(from_json(keywords_json, '["VARCHAR"]')), ', ') as keywords,
    array_to_string(
        list_sort(list_distinct(list_transform(
            from_json(contracts_json, '[{"winner_name": "VARCHAR"}]'), lambda c: c.winner_name
        ))),
        ', '
    ) as winners,
    first_seen_at,
    coalesce(is_baseline, false) as is_baseline,
    lat,
    lon
from {{ ref('stg_egp_contracts') }}
