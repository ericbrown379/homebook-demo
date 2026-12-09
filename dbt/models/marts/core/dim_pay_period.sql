{{ config(materialized='view') }}

-- Biweekly pay periods generated forward from var('pay_anchor_date'), the
-- first payday on the grid, through a year past today. Only the date grid
-- lives here, so nothing needs manual upkeep as periods roll by.
-- Materialized as a view (not the marts default of table) so `status`
-- (past/current/future) evaluates current_date fresh on every query,
-- instead of being frozen at whenever the daily dbt build last ran.
with periods as (
    select
        date '{{ var("pay_anchor_date") }}' + (n * 14) * interval 1 day as pay_period_key
    from generate_series(
        0,
        date_diff('day', date '{{ var("pay_anchor_date") }}', current_date) // 14 + 26
    ) as t(n)
)

select
    pay_period_key,
    pay_period_key + interval 13 day as pay_period_end,
    strftime(pay_period_key, '%b %-d') || ' - ' || strftime(pay_period_key + interval 13 day, '%b %-d') as label,
    case
        when pay_period_key + interval 13 day < current_date then 'past'
        when current_date between pay_period_key and pay_period_key + interval 13 day then 'current'
        else 'future'
    end as status
from periods
order by pay_period_key
