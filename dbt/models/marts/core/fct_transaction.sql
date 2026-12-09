{{ config(materialized='view') }}

-- The transaction feed the app reads: one shared category vocabulary and
-- sign convention (negative = money out). See int_transactions_categorized
-- for how Plaid's categories are mapped.
--
-- spend_kind (Bill / Need / Want / Warning sign) comes from seeds.spend_groups
-- and says what kind of money a spend_group is, so a page can flag habits and
-- warning signs without treating rent as overspending.
select
    t.source,
    t.account_id,
    t.transaction_id,
    t.posted,
    t.amount,
    t.description,
    t.category,
    t.spend_group,
    coalesce(g.spend_kind, 'Other') as spend_kind,
    t.channel
from {{ ref('int_transactions_categorized') }} as t
left join {{ ref('spend_groups') }} as g using (spend_group)
