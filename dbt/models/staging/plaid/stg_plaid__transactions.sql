-- Plaid's Sync API only returns new/changed transactions past its stored
-- cursor, so a re-run shouldn't reproduce a transaction_id. Dedup anyway:
-- modified transactions are appended as new rows, so the newest version wins.
with ranked as (
    select
        item_id,
        account_id,
        transaction_id,
        posted,
        amount,
        name,
        merchant_name,
        pfc_primary,
        pfc_detailed,
        pending,
        json_extract_string(raw_json, '$.payment_channel') as payment_channel,
        json_extract_string(raw_json, '$.pending_transaction_id') as pending_transaction_id,
        ingested_at,
        row_number() over (
            partition by transaction_id
            order by ingested_at desc
        ) as rn
    from {{ source('plaid', 'plaid_transactions') }}
)

select
    item_id,
    account_id,
    transaction_id,
    posted,
    amount,
    name,
    merchant_name,
    pfc_primary,
    pfc_detailed,
    payment_channel,
    pending
from ranked
where rn = 1
    -- A pending charge and its posted version arrive under different
    -- transaction_ids; the posted row names the pending one it replaces.
    -- Keeping both would count the charge twice.
    and transaction_id not in (
        select pending_transaction_id from ranked where pending_transaction_id is not null
    )
    -- Plaid reports a deleted transaction once, on the next sync;
    -- the loader records those ids so they can be dropped here.
    and transaction_id not in (
        select transaction_id from {{ source('plaid', 'plaid_removed_transactions') }}
    )
