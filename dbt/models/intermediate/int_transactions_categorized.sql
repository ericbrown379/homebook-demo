-- Puts every Plaid transaction on one shared category vocabulary. Plaid's own
-- personal_finance_category is matched at the detailed level first, then the
-- primary level, then 'Uncategorized'. A hand override by exact merchant wins
-- over both.
--
-- Amount sign is normalized here: Plaid's convention is positive = money out,
-- negative = money in, the opposite of this project's convention (negative =
-- spend, positive = income). Plaid's amount is flipped once, here, so every
-- model downstream reads it the same way.
--
-- spend_group splits each category into the groups a budget is managed by
-- (Groceries vs Restaurants vs Coffee Shops vs Food Delivery, Convenience
-- Stores, Online Shopping...). Resolved in this order: a hand override
-- (merchant_category_overrides spend_group), then the most specific
-- spend_group_crosswalk row for the category (channel counts more than Plaid
-- detail, so any online Shopping is Online Shopping), then the category
-- itself. channel is Plaid's payment_channel.
--
-- The production project also unions a second bank feed with no category
-- field, categorized by a keyword crosswalk; the demo runs on Plaid alone.
with plaid_categorized as (
    select
        'plaid' as source,
        t.account_id,
        t.transaction_id,
        t.posted,
        -t.amount as amount,
        coalesce(t.merchant_name, t.name) as description,
        coalesce(mo.category, pd.category, pp.category, 'Uncategorized') as category,
        t.pfc_detailed,
        t.payment_channel,
        nullif(mo.spend_group, '') as forced_group
    from {{ ref('stg_plaid__transactions') }} as t
    -- Hand overrides by exact merchant, for things Plaid's taxonomy gets
    -- wrong for this budget (subscriptions land in Entertainment).
    left join {{ ref('merchant_category_overrides') }} as mo
        on lower(coalesce(t.merchant_name, t.name)) = lower(mo.merchant)
    left join {{ ref('pfc_detailed_crosswalk') }} as pd on t.pfc_detailed = pd.pfc_detailed
    left join {{ ref('pfc_primary_crosswalk') }} as pp on t.pfc_primary = pp.pfc_primary
),

group_matches as (
    select
        u.transaction_id,
        g.spend_group,
        row_number() over (
            partition by u.transaction_id
            order by (nullif(g.payment_channel, '') is not null)::int * 2
                   + (nullif(g.pfc_detailed, '') is not null)::int desc
        ) as rn
    from plaid_categorized as u
    join {{ ref('spend_group_crosswalk') }} as g
        on g.category = u.category
        and (nullif(g.pfc_detailed, '') is null or g.pfc_detailed = u.pfc_detailed)
        and (nullif(g.payment_channel, '') is null or g.payment_channel = u.payment_channel)
)

select
    u.source,
    u.account_id,
    u.transaction_id,
    u.posted,
    u.amount,
    u.description,
    u.category,
    coalesce(u.forced_group, m.spend_group, u.category) as spend_group,
    case u.payment_channel
        when 'online' then 'Online'
        when 'in store' then 'In store'
        when 'other' then 'Other'
        else 'Unknown'
    end as channel
from plaid_categorized as u
left join group_matches as m
    on m.transaction_id = u.transaction_id
    and m.rn = 1
