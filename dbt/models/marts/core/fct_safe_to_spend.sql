{{ config(materialized='view') }}

-- One row: how much can be spent today without the projected balance
-- dipping under var('cash_floor') before the next paycheck lands.
--
-- The lowest point before payday is what matters, not today's balance: a
-- rent payment due in five days uses money that looks free today.
with forecast as (
    select * from {{ ref('fct_cash_forecast') }}
),

next_payday as (
    select min(forecast_date) as next_payday
    from forecast
    where is_payday and forecast_date > current_date
),

until_payday as (
    select f.*
    from forecast as f
    cross join next_payday as p
    where f.forecast_date < coalesce(p.next_payday, current_date + 14)
)

select
    current_date as as_of_date,
    any_value(u.opening_balance) as liquid_balance,
    any_value(u.balance_as_of) as balance_as_of,
    any_value(p.next_payday) as next_payday,
    round(sum(u.recurring_out), 2) as bills_before_payday,
    round(sum(u.variable_out), 2) as variable_spend_before_payday,
    round(min(u.projected_balance), 2) as lowest_balance_before_payday,
    min_by(u.forecast_date, u.projected_balance) as lowest_balance_date,
    {{ var('cash_floor', 500) }} as cash_floor,
    round(greatest(0, min(u.projected_balance) - {{ var('cash_floor', 500) }}), 2) as safe_to_spend
from until_payday as u
cross join next_payday as p
