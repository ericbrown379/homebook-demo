-- One row per account per ingestion run, not deduped by day here.
select
    item_id,
    account_id,
    name,
    official_name,
    type,
    subtype,
    balance_current,
    balance_available,
    iso_currency_code,
    ingested_at
from {{ source('plaid', 'plaid_accounts') }}
