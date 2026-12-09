-- One row per debt account (credit cards, student loans, mortgages) with
-- its current balance and, for cards, utilization: balance / limit, the
-- second-biggest factor in a credit score after payment history. Lenders
-- and score models look at both each card and the total; under 30% is the
-- usual guideline, under 10% scores best.
--
-- Balance and limit come from the account snapshot (Plaid reports the
-- limit under balances.limit); rates, payments and dates come from
-- Liabilities.
with accounts as (
    select
        account_id,
        name as account_name,
        official_name,
        subtype,
        balance_current,
        json_extract_string(raw_json, '$.balances.limit')::double as credit_limit
    from {{ source('plaid', 'plaid_accounts') }}
    qualify row_number() over (partition by account_id order by ingested_at desc) = 1
)

select
    l.item_id as institution,
    l.account_id,
    a.account_name,
    l.liability_type,
    a.subtype,
    a.balance_current as current_balance,
    a.credit_limit,
    case
        when l.liability_type = 'credit' and a.credit_limit > 0
            then round(a.balance_current / a.credit_limit, 4)
    end as utilization,
    l.purchase_apr,
    l.interest_rate,
    l.minimum_payment_amount,
    l.next_payment_due_date,
    l.last_statement_balance,
    l.last_payment_amount,
    l.last_payment_date,
    l.is_overdue,
    l.loan_name,
    l.loan_status,
    l.repayment_plan,
    l.expected_payoff_date,
    l.ingested_at as as_of
from {{ ref('stg_plaid__liabilities') }} as l
left join accounts as a using (account_id)
