-- Jobs marts must be internally consistent.

select 'daily' as mart, board as key
from {{ ref('jobs_postings_daily') }}
where postings < 1 or companies > postings or with_salary > postings

union all

select 'board_health', board
from {{ ref('jobs_board_health') }}
where postings_7d > postings_total or companies > postings_total

union all

select 'company_hiring', company_key
from {{ ref('jobs_company_hiring') }}
where postings_30d > postings_total or len(boards) < 1

union all

select 'pay_growth', role_family
from {{ ref('jobs_pay_growth') }}
where open_to_thailand_28d > postings_28d or postings_28d + postings_prev_28d < 1
    or with_salary > postings_28d + postings_prev_28d

union all

select 'thai_pay_growth', industry
from {{ ref('jobs_thai_pay_growth') }}
where quarters_4q > 4 or quarters_prev_4q > 4
    or employed_k_4q < 0 or employed_k_prev_4q < 0 or wage_baht <= 0
