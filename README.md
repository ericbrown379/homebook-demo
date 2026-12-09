# Homebook Demo

A public demo of Homebook, a personal finance platform. It has a Plaid ingest layer, a dbt warehouse on DuckDB, Streamlit dashboards and AI agents that call finance tools.

**Every number in this repo is synthetic.** The person, banks, merchants and amounts are invented. Nothing comes from a real account.

## Synthetic data

`synthetic/generate.py` builds a DuckDB warehouse that matches the production loader's raw Plaid tables column for column:

| Table | Contents |
|---|---|
| `raw.plaid_transactions` | 18 months of Plaid Sync rows with `raw_json` and Plaid's category labels |
| `raw.plaid_removed_transactions` | Transaction ids Plaid later reported as deleted |
| `raw.plaid_accounts` | Daily balance snapshots for checking, savings, a credit card and a student loan |
| `raw.plaid_liabilities` | Monthly card and loan snapshots (APR, statement, minimum payment) |

The data includes the sync problems a real Plaid pipeline has to handle, so the staging models have real work to do:

- **Pending charges:** they post later under a new id, and the posted row points back to the pending one.
- **Modified transactions:** the same id is sent again with a new amount, such as a tip added after the first charge.
- **Removed transactions:** duplicate charges that Plaid later deletes.

Balances come from the transaction ledger, so the accounts and transactions agree. The same `--seed` always produces the same database.

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m synthetic.generate --out demo.duckdb   # --seed, --start, --months
.venv/bin/python -m pytest
```

Amounts use Plaid's sign convention: positive is money out, negative is money in.
