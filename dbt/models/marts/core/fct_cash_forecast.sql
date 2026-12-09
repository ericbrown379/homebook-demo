{{ config(materialized='view') }}

-- Day-by-day projected cash across the liquid (Plaid depository) accounts,
-- from today forward {{ var('forecast_days', 45) }} days.
--
--   projected_balance = today's balance
--                     + expected paychecks and other recurring income
--                     - expected recurring bills (int_recurring_cash_flows)
--                     - average daily spend on everything else
--
-- Balances are summed across accounts: transfers between your own accounts
-- net to zero, so a per-account view would need a transfer plan this model
-- doesn't have. below_floor flags days under var('cash_floor').
--
-- View, not table, so "today" is the day you look at it, not the day dbt ran.
with liquid_accounts as (
    select account_id
    from {{ ref('stg_plaid__accounts') }}
    where type = 'depository'
    group by 1
),

latest_balance as (
    select
        account_id,
        coalesce(balance_available, balance_current) as balance,
        ingested_at
    from {{ ref('stg_plaid__accounts') }}
    where type = 'depository'
    qualify row_number() over (partition by account_id order by ingested_at desc) = 1
),

opening as (
    select sum(balance) as opening_balance, max(ingested_at) as balance_as_of
    from latest_balance
),

active_streams as (
    select * from {{ ref('int_recurring_cash_flows') }} where is_active
),

-- Next 12 occurrences per stream; anything up to 4 days overdue is assumed
-- to still be coming and lands on today, older misses are dropped.
occurrences as (
    select
        s.display_name,
        s.category,
        s.direction,
        s.forecast_amount,
        case
            when s.cadence_days = 30 then (s.last_seen + k * interval 1 month)::date
            else (s.last_seen + k * s.cadence_days * interval 1 day)::date
        end as due_date
    from active_streams as s
    cross join generate_series(1, 12) as t(k)
),

events as (
    select
        greatest(due_date, current_date) as event_date,
        display_name,
        category,
        forecast_amount as amount
    from occurrences
    -- Sub-dollar interest credits are real but just clutter the event list.
    where abs(forecast_amount) >= 1
      and due_date >= current_date - 4
      and due_date < current_date + {{ var('forecast_days', 45) }}
),

-- Everything that isn't a recurring stream, averaged per day over the last
-- 90 days: groceries, dining, gas, P2P, irregular card payments. Money out
-- only; one-off money in (refunds, Zelle received) isn't counted on, which
-- keeps the forecast on the cautious side.
recurring_keys as (
    select merchant_key from active_streams where direction = -1
),

variable_spend as (
    select
        -- coalesce: with no non-recurring outflows (all day-to-day spending
        -- on a card) the sum is null, which would null every projection.
        coalesce(round(-sum(t.amount) / 90.0, 2), 0) as daily_variable_spend
    from {{ ref('fct_transaction') }} as t
    inner join liquid_accounts using (account_id)
    where t.posted >= current_date - interval 90 day
      and t.posted < current_date
      and t.amount < 0
      and t.category <> 'Internal Transfer'
      and trim(regexp_replace(
              regexp_replace(lower(t.description), '[0-9#*]+', '', 'g'),
              '\s+', ' ', 'g'
          )) not in (select merchant_key from recurring_keys)
),

days as (
    select (current_date + n * interval 1 day)::date as forecast_date
    from generate_series(0, {{ var('forecast_days', 45) }} - 1) as t(n)
),

daily as (
    select
        d.forecast_date,
        coalesce(sum(e.amount) filter (where e.amount > 0), 0) as recurring_in,
        coalesce(-sum(e.amount) filter (where e.amount < 0), 0) as recurring_out,
        string_agg(
            e.display_name || ' ' || case when e.amount > 0 then '+' else '-' end
                || '$' || round(abs(e.amount), 0)::integer,
            ', ' order by e.amount
        ) as events,
        bool_or(e.category = 'Payroll Income') as is_payday
    from days as d
    left join events as e on e.event_date = d.forecast_date
    group by d.forecast_date
)

select
    d.forecast_date,
    d.recurring_in,
    d.recurring_out,
    v.daily_variable_spend as variable_out,
    d.recurring_in - d.recurring_out - v.daily_variable_spend as net_change,
    round(
        o.opening_balance + sum(d.recurring_in - d.recurring_out - v.daily_variable_spend)
            over (order by d.forecast_date rows between unbounded preceding and current row),
        2
    ) as projected_balance,
    coalesce(d.is_payday, false) as is_payday,
    d.events,
    o.opening_balance,
    o.balance_as_of
from daily as d
cross join opening as o
cross join variable_spend as v
order by d.forecast_date
