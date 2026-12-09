-- Latest Plaid Liabilities snapshot per account: credit cards, student
-- loans, mortgages. raw.plaid_liabilities keeps Plaid's object verbatim
-- (minus account_number, stripped at load); the fields the marts use are
-- pulled out here. Columns that don't apply to a liability_type are null.
with latest as (
    select *
    from {{ source('plaid', 'plaid_liabilities') }}
    qualify row_number() over (partition by account_id order by ingested_at desc) = 1
)

select
    item_id,
    account_id,
    liability_type,
    ingested_at,

    -- Shared by cards and loans
    json_extract_string(raw_json, '$.is_overdue')::boolean as is_overdue,
    json_extract_string(raw_json, '$.last_statement_balance')::double as last_statement_balance,
    json_extract_string(raw_json, '$.last_statement_issue_date')::date as last_statement_issue_date,
    json_extract_string(raw_json, '$.last_payment_amount')::double as last_payment_amount,
    json_extract_string(raw_json, '$.last_payment_date')::date as last_payment_date,
    -- Cards and student loans name these differently; mortgages use
    -- next_monthly_payment.
    coalesce(
        json_extract_string(raw_json, '$.minimum_payment_amount')::double,
        json_extract_string(raw_json, '$.next_monthly_payment')::double
    ) as minimum_payment_amount,
    json_extract_string(raw_json, '$.next_payment_due_date')::date as next_payment_due_date,

    -- Credit cards: the purchase APR is the one that applies to a carried
    -- balance; cash-advance and promo APRs stay in raw_json.
    (
        select json_extract_string(apr, '$.apr_percentage')::double
        from (select unnest(json_extract(raw_json, '$.aprs[*]')) as apr)
        where json_extract_string(apr, '$.apr_type') = 'purchase_apr'
        limit 1
    ) as purchase_apr,

    -- Loans
    coalesce(
        json_extract_string(raw_json, '$.interest_rate_percentage')::double,
        json_extract_string(raw_json, '$.interest_rate.percentage')::double
    ) as interest_rate,
    json_extract_string(raw_json, '$.loan_name') as loan_name,
    json_extract_string(raw_json, '$.loan_status.type') as loan_status,
    json_extract_string(raw_json, '$.repayment_plan.type') as repayment_plan,
    coalesce(
        json_extract_string(raw_json, '$.expected_payoff_date')::date,
        json_extract_string(raw_json, '$.maturity_date')::date
    ) as expected_payoff_date,
    json_extract_string(raw_json, '$.origination_principal_amount')::double as origination_principal,
    json_extract_string(raw_json, '$.outstanding_interest_amount')::double as outstanding_interest
from latest
