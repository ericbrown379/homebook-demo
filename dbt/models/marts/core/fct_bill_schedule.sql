{{ config(materialized='view') }}

-- Grain: one row per recurring bill per pay period it falls due in.
-- Bills come from the hand-curated recurring_bills seed (edit the CSV, then
-- `dbt seed`). Monthly bills land in whichever pay period contains their due
-- day; per_paycheck bills (rent split across paychecks) land in every period.
-- paid_amount is what actually left the accounts for that bill inside the
-- period, matched on the seed's match_pattern against the description.
-- A view so the Budget page sees current_date-relative periods fresh.
with bills as (
    select * from {{ ref('recurring_bills') }}
    where is_active
),

periods as (
    select pay_period_key, pay_period_end from {{ ref('dim_pay_period') }}
),

months as (
    select cast(m as date) as month_start
    from generate_series(
        (select date_trunc('month', min(pay_period_key)) from periods),
        (select date_trunc('month', max(pay_period_end)) from periods),
        interval 1 month
    ) as t(m)
),

due as (
    select
        b.bill, b.budget_category, b.cadence, b.amount as expected_amount, b.notes,
        b.match_pattern,
        month_start
            + (least(b.due_day, day(last_day(month_start))) - 1) * interval 1 day as due_date
    from bills as b
    cross join months
    where b.cadence = 'monthly'

    union all

    select
        b.bill, b.budget_category, b.cadence, b.amount, b.notes, b.match_pattern,
        p.pay_period_key as due_date
    from bills as b
    cross join periods as p
    where b.cadence = 'per_paycheck'
),

scheduled as (
    select p.pay_period_key, p.pay_period_end, d.*
    from due as d
    join periods as p
        on cast(d.due_date as date) between p.pay_period_key and p.pay_period_end
),

paid as (
    select p.pay_period_key, b.bill, sum(-t.amount) as paid_amount
    from {{ ref('fct_transaction') }} as t
    join bills as b on lower(t.description) like b.match_pattern
    join periods as p on t.posted between p.pay_period_key and p.pay_period_end
    where t.amount < 0
    group by all
)

select
    s.pay_period_key,
    s.bill,
    s.budget_category,
    s.cadence,
    cast(s.due_date as date) as due_date,
    s.expected_amount,
    coalesce(pd.paid_amount, 0) as paid_amount,
    s.notes
from scheduled as s
left join paid as pd
    on s.pay_period_key = pd.pay_period_key and s.bill = pd.bill
