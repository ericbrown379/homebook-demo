# SEC EDGAR fundamentals (Databricks Free Edition)

Point-in-time company fundamentals for every SEC filer, built with PySpark on Databricks
from SEC's free XBRL bulk file. Homebook's invest agent uses them in place of a rate-limited
paid API. Only public data goes to Databricks; only the finished table comes back. No
personal finance data leaves the machine.

This is the production code, run as a two-task Databricks job on serverless compute. The
first full run (2026-12-09, about 42 minutes) read 14,054,730 facts from 14,576 filers and
built 239,875 quarters for 4,882 tickers, 2008 to 2026.

```
SEC companyfacts.zip ──curl──> UC volume raw/ ──01──> bronze_facts (1 row per XBRL fact)
                                                └─02──> gold_fundamentals_quarterly
                                                        └─> export/ Parquet ──> data/sec/ ──load.py──> raw.sec_fundamentals_quarterly (DuckDB)
```

| File | Runs on | Does |
|---|---|---|
| `concept_map.py` | both | Which XBRL tags feed which metric, with priority |
| `01_ingest_companyfacts.py` | Databricks | Unzip, parse JSON with an explicit MAP schema, explode to one row per fact |
| `02_fundamentals_quarterly.py` | Databricks | Point-in-time dedupe, derive Q4, rolling TTM, ratios, per-share values, Parquet export |
| `refresh.sh` | laptop | Download from SEC, upload, run the job, pull the export, load |
| `load.py` | laptop | Parquet -> `raw.sec_fundamentals_quarterly` |

## Grain and key columns

One row per `(ticker, period_end)`, quarterly, about 10+ years per company.

- `available_date`: filing date of the newest filing used. **Backtests join on this, not `period_end`.**
- TTM flows: `revenue`, `gross_profit`, `operating_income`, `net_income`, `operating_cash_flow`, `capex`, `free_cash_flow`, `ebitda`
- Balance sheet at quarter end: `assets`, `equity`, `cash`, `total_debt`, ...
- Ratios: `gross_margin`, `operating_margin`, `net_margin`, `return_on_equity`, `return_on_assets`, `current_ratio`, `quick_ratio`, `cash_ratio`, `debt_to_equity`, `interest_coverage`, `ocf_to_sales`, `revenue_growth_yoy`
- Per share (multiply by price locally for P/E, P/B, P/S, P/FCF, EV/EBITDA): `eps_ttm`, `book_per_share`, `sales_per_share`, `fcf_per_share`, `ebitda_per_share`, `net_debt_per_share`

## One-time setup

1. `brew tap databricks/tap && brew install databricks`, then `databricks auth login` (Free Edition workspace URL).
2. Import this folder into the workspace (Git folder, or `databricks workspace import-dir sec_edgar /Workspace/Users/<you>/sec_edgar`). The notebooks import `concept_map.py` from their own folder.
3. Create a job with two notebook tasks, `01` then `02`, serverless. Note its id.
4. Export in your shell: `SEC_USER_AGENT="Your Name your@email"` (SEC requires it), `SEC_JOB_ID=...`.
5. `bash sec_edgar/refresh.sh`. Weekly is plenty: filers report quarterly.

## How production Homebook uses it

A dbt staging model with not-null tests on `ticker`, `period_end` and `available_date` sits on
the raw table. The invest agent reads the newest row per ticker and multiplies the per-share
values by the latest price for P/E, P/B, P/S and EV/EBITDA. That code is not in this repo.

## Known gaps

- Banks and insurers: no gross profit / current assets; their ratios come out NULL (same as FMP).
- IFRS filers (`ifrs-full` taxonomy) are skipped; add their tags to `concept_map.py` if needed.
- Values are as first reported. Restatements are ignored on purpose (point in time).
- EPS is net income / cover-page shares, not the reported diluted EPS.
- First full run 2026-12-09. Margins, current ratio and P/S matched FMP's TTM figures for AMZN,
  CSCO and GE; ROE differs a little (ending vs average equity). Not yet checked against a 10-K.
- **Cash flow TTM is almost always NULL (bug, 02).** 10-Qs report cash flow year to date
  (6 and 9 months), not by quarter, so only Q1 passes the 80-100 day filter and TTM never
  gets 4 quarters. Hits `operating_cash_flow`, `capex`, `free_cash_flow`,
  `depreciation_amortization`, so `ebitda` too: FCF is NULL for 4,833 of 4,882 tickers.
  Fix: derive discrete quarters from YTD differences (Q2 = H1 - Q1, Q3 = 9M - H1).
- **`total_debt` is 0 when neither debt tag is filed (bug, 02).** `coalesce(..., 0)` on both
  legs: 2,505 of 4,882 tickers. Homebook blanks debt to equity and EV for these.
- **Debt undercounted for some filers.** GE debt to equity 0.13 vs FMP 1.10: the concept map
  misses their debt tags. Check `concept_map.py` debt concepts.
- Gross margin NULL where the filer tags cost of revenue but no `GrossProfit` (AMZN, GE).
