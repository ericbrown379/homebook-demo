# Homebook Demo

A public demo of Homebook, a personal finance platform. It has a Plaid ingest layer, a dbt warehouse on DuckDB, Streamlit dashboards and AI agents that call finance tools.

**Every number in this repo is synthetic.** The person, banks, merchants and amounts are invented. Nothing comes from a real account.

**Live demo:** _link added after deploy_

## Tech stack

| Area | Production Homebook | In this repo |
|---|---|---|
| Ingestion | Plaid (transactions, balances, liabilities, investments); bank statement PDFs through an asset-triggered Airflow DAG; structured credit report reviews from all three bureaus | Synthetic generator that writes the same raw Plaid tables |
| Warehouse and modeling | dbt on MotherDuck (DuckDB): staging → intermediate → marts, tested at every layer | The same dbt models and tests on local DuckDB |
| Distributed processing | **Databricks** with **PySpark** on serverless compute and **Unity Catalog**: SEC EDGAR XBRL filings, 14M+ facts from 14,500+ companies, built into 240K quarters of point-in-time fundamentals for 4,800+ tickers, exported as Parquet into the warehouse | The production PySpark notebooks and job script in [`sec_edgar/`](sec_edgar/) |
| Orchestration | Airflow (asset-triggered DAGs), GitHub Actions and launchd for the daily load, Databricks Jobs for the Spark pipeline | `dbt build` on app start |
| AI agents | Claude agents (via litellm) calling warehouse tools through a custom MCP server: spending Q&A, year planning, and an invest analyst gated on savings readiness | Described only |
| App | Streamlit, Plotly | Streamlit, Plotly |
| Quality | dbt tests, pytest | 35 dbt tests, pytest on the generator |

## Run the app

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/streamlit run streamlit_app.py
```

On start the app generates 18 months of synthetic data ending yesterday, runs `dbt build` (models and tests) into a temporary DuckDB file, and reads every view from the dbt marts. The build reruns once a day.

| Tab | Reads |
|---|---|
| Cash forecast | `fct_cash_forecast`, `fct_safe_to_spend`, `int_recurring_cash_flows` |
| Spending | `fct_transaction` by spend group and kind |
| Bills | `fct_bill_schedule` by pay period |
| Debt | `fct_liability` |
| Pipeline & data quality | raw vs staging row counts, and this build's dbt results |
| Architecture | the production system this demo is cut from |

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

Balances come from the transaction ledger, so the accounts and transactions agree. The data ends yesterday by default, so the forecast models always have recent history. The same `--seed` and `--end` always produce the same database.

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m synthetic.generate --out demo.duckdb   # --seed, --end, --months
.venv/bin/python -m pytest
```

Amounts use Plaid's sign convention: positive is money out, negative is money in.

## dbt warehouse

`dbt/` is the production project's Plaid path, run on the synthetic data. It builds staging, intermediate and mart layers, with 35 tests:

| Layer | Models |
|---|---|
| Staging | `stg_plaid__transactions` (dedupe, pending replaced by posted, removed dropped), `stg_plaid__accounts`, `stg_plaid__liabilities` |
| Intermediate | `int_transactions_categorized` (Plaid categories to one budget vocabulary, sign flip), `int_recurring_cash_flows` (detects bills and paychecks by cadence) |
| Marts | `fct_transaction`, `fct_cash_forecast`, `fct_safe_to_spend`, `fct_bill_schedule`, `fct_liability`, `dim_pay_period` |

```bash
cd dbt && ../.venv/bin/dbt build --profiles-dir .
```

## Databricks: SEC fundamentals

[`sec_edgar/`](sec_edgar/) is the production Spark pipeline, unchanged except for where it loads. It turns SEC's XBRL bulk file into point-in-time quarterly fundamentals:

- **Bronze:** repacks an unsplittable zip into 64 gzip NDJSON shards so Spark reads in parallel, parses with an explicit `MapType` schema, and explodes to one row per fact (14M+ rows).
- **Silver:** first-reported values only (no restatement look-ahead), derives Q4 from the 10-K minus three 10-Qs, and builds rolling trailing-twelve-month sums with window functions.
- **Gold:** margins, returns, liquidity and leverage ratios, per-share values, and an `available_date` for backtests that avoid look-ahead.

It needs a Databricks workspace (Free Edition works). See [`sec_edgar/README.md`](sec_edgar/README.md) for setup and known gaps.
