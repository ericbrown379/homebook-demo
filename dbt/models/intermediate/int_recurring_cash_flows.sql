-- Repeating money in and out of the liquid (Plaid depository) accounts:
-- paychecks, rent, loan payments, utilities, insurance. One row per
-- normalized merchant + direction that has a detectable rhythm.
--
-- Keyed on merchant, not account: the same bill can move between accounts,
-- and the forecast pools the liquid accounts anyway. account_name is just the
-- account it was last paid from.
--
-- Only bill-like categories qualify (fixed essentials, investment
-- contributions, card payments, services, income). Coffee, groceries and
-- gas also repeat, but their timing and amount wander, so the forecast
-- treats them as an average daily burn instead of dated events.
--
-- Card-only charges (a phone bill on the credit card) don't move cash until
-- the card is paid, so they show up here through the Credit Card Payment
-- stream, not on their own.
--
-- View, not table: is_active and next_expected_date depend on current_date.
with liquid_accounts as (
    select account_id, any_value(name) as account_name
    from {{ ref('stg_plaid__accounts') }}
    where type = 'depository'
    group by 1
),

txn as (
    select
        t.account_id,
        a.account_name,
        t.posted,
        t.amount,
        t.category,
        t.description,
        trim(regexp_replace(
            regexp_replace(lower(t.description), '[0-9#*]+', '', 'g'),
            '\s+', ' ', 'g'
        )) as merchant_key
    from {{ ref('fct_transaction') }} as t
    inner join liquid_accounts as a using (account_id)
    left join {{ ref('category_tiers') }} as c using (category)
    where t.posted >= current_date - interval 180 day
      and (
          c.tier in ('Essential-Fixed', 'Investment')
          or t.category in (
              'Services', 'Credit Card Payment', 'BNPL Purchases',
              'Payroll Income', 'Interest Income'
          )
      )
),

-- Collapse same-day hits (split deposits, a pending/posted pair that slipped
-- through) so they don't read as a 0-day gap.
daily as (
    select
        merchant_key,
        sign(amount)::integer as direction,
        posted,
        sum(amount) as amount,
        max(account_name) as account_name,
        any_value(category) as category,
        any_value(description) as description
    from txn
    group by merchant_key, direction, posted
),

gaps as (
    select
        *,
        date_diff('day', lag(posted) over stream, posted) as gap_days,
        row_number() over (
            partition by merchant_key, direction
            order by posted desc
        ) as recency
    from daily
    window stream as (partition by merchant_key, direction order by posted)
),

streams as (
    select
        merchant_key,
        direction,
        max_by(account_name, posted) as account_name,
        mode(category) as category,
        max_by(description, posted) as display_name,
        count(*) as occurrences,
        median(gap_days) as median_gap_days,
        min(posted) as first_seen,
        max(posted) as last_seen,
        -- Latest three, so a raise or a rate change shows up quickly.
        median(amount) filter (where recency <= 3) as typical_amount
    from gaps
    group by merchant_key, direction
    having count(*) >= 3
),

with_cadence as (
    select
        *,
        case
            when median_gap_days between 6 and 8 then 7
            when median_gap_days between 13 and 16 then 14
            when median_gap_days between 26 and 35 then 30
        end as cadence_days
    from streams
),

regularity as (
    -- Share of gaps that land near the cadence. Weeds out a merchant that
    -- happens to have a 14-day median but is really irregular.
    select
        g.merchant_key,
        g.direction,
        avg(case
            when abs(g.gap_days - w.cadence_days) <= greatest(3, w.cadence_days * 0.2) then 1.0
            else 0.0
        end) as regularity
    from gaps as g
    inner join with_cadence as w using (merchant_key, direction)
    where g.gap_days is not null
      and w.cadence_days is not null
    group by all
),

-- What each outgoing stream actually cost per cycle over its last ~3
-- months (84 days for weekly/biweekly, 90 for monthly). One typical
-- payment misleads when a bill is split or has extra charges: rent paid in
-- uneven pieces around each payday, or an occasional add-on charge that
-- makes a monthly bill look biweekly. Averaging the real total keeps the
-- forecast's monthly cost equal to what was actually paid.
cycle_cost as (
    select
        d.merchant_key,
        d.direction,
        sum(d.amount) / any_value(case when w.cadence_days = 30 then 3 else 84 / w.cadence_days end)
            as per_cycle_amount
    from daily as d
    inner join with_cadence as w using (merchant_key, direction)
    where w.cadence_days is not null
      and d.posted >= current_date - case when w.cadence_days = 30 then 90 else 84 end
    group by all
),

final as (
    select
        w.account_name,
        w.merchant_key,
        w.display_name,
        w.category,
        w.direction,
        w.cadence_days,
        w.occurrences,
        round(r.regularity, 2) as regularity,
        w.first_seen,
        w.last_seen,
        round(w.typical_amount, 2) as typical_amount,
        -- Income uses the latest typical deposit (a raise shows up at once);
        -- bills use the averaged real cost per cycle.
        round(case
            when w.direction > 0 then w.typical_amount
            else coalesce(c.per_cycle_amount, w.typical_amount)
        end, 2) as forecast_amount,
        case
            when w.cadence_days = 30 then (w.last_seen + interval 1 month)::date
            else (w.last_seen + w.cadence_days * interval 1 day)::date
        end as next_expected_date
    from with_cadence as w
    inner join regularity as r using (merchant_key, direction)
    left join cycle_cost as c using (merchant_key, direction)
    where w.cadence_days is not null
      and r.regularity >= 0.5
)

select
    *,
    -- Missed by more than half a cycle plus a few days: treat as stopped
    -- (cancelled subscription, paid-off loan) rather than forecast it.
    next_expected_date >= current_date - (cadence_days / 2 + 4)::integer as is_active
from final
