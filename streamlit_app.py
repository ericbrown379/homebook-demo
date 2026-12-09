"""Homebook demo: a personal finance platform running on synthetic data.

On start it generates 18 months of fake Plaid data and runs `dbt build`
(models + tests) into a local DuckDB file, then every view below reads the
dbt marts. Nothing here touches a real account.
"""

from __future__ import annotations

from datetime import date

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app import theme
from app.build import build

st.set_page_config(page_title="Homebook demo", page_icon="📒", layout="wide")


@st.cache_resource(show_spinner="Generating synthetic data and running dbt build…")
def warehouse(day: date):
    """One build per process per day, so the data always ends yesterday."""
    return build()


result = warehouse(date.today())


def q(sql: str) -> pd.DataFrame:
    with duckdb.connect(str(result.db_path), read_only=True) as conn:
        return conn.execute(sql).df()


def money(x: float | None) -> str:
    return "n/a" if x is None or pd.isna(x) else f"${x:,.0f}"


# --- Header --------------------------------------------------------------------

st.title("Homebook")
st.markdown(
    "A personal finance platform: Plaid ingestion, a tested dbt warehouse, cash "
    "forecasting and AI agents. **This demo runs on synthetic data.** The person, "
    "banks, merchants and amounts are invented, and the data is regenerated daily."
)
if not result.dbt_ok:
    st.error("dbt build reported problems:\n\n" + "\n".join(result.errors))

safe = q("select * from marts.fct_safe_to_spend").iloc[0]
card = q("select * from marts.fct_liability where liability_type = 'credit'").iloc[0]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Safe to spend today", money(safe.safe_to_spend),
          help=f"Lowest projected balance before payday minus the ${safe.cash_floor:,.0f} cash floor.")
c2.metric("Cash across checking and savings", money(safe.liquid_balance))
c3.metric("Next payday", pd.Timestamp(safe.next_payday).strftime("%a %b %-d"))
c4.metric("Card utilization", f"{card.utilization:.0%}",
          help="Balance over limit. Under 30% is the usual guideline; under 10% scores best.")

tabs = st.tabs(["Cash forecast", "Spending", "Bills", "Debt", "Pipeline & data quality", "Architecture"])

# --- Cash forecast ---------------------------------------------------------------

with tabs[0]:
    fc = q("select forecast_date, projected_balance, events, is_payday from marts.fct_cash_forecast order by 1")
    floor = float(safe.cash_floor)
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=fc.forecast_date, y=fc.projected_balance, mode="lines", name="Projected balance",
        line=dict(color=theme.BLUE, width=2),
        customdata=fc.events.fillna(""),
        hovertemplate="%{x|%a %b %-d}<br><b>$%{y:,.0f}</b><br>%{customdata}<extra></extra>",
    ))
    pays = fc[fc.is_payday]
    fig.add_trace(go.Scatter(
        x=pays.forecast_date, y=pays.projected_balance, mode="markers", name="Payday",
        marker=dict(color=theme.BLUE, size=9, line=dict(color="#FFFFFF", width=2)),
        hovertemplate="Payday %{x|%b %-d}<extra></extra>",
    ))
    fig.add_hline(y=floor, line=dict(color=theme.AMBER, width=2, dash="dash"),
                  annotation_text=f"Cash floor ${floor:,.0f}", annotation_position="bottom left",
                  annotation_font_color=theme.MUTED)
    fig.update_layout(template=theme.TEMPLATE, height=380, showlegend=False, hovermode="x",
                      yaxis_tickprefix="$", yaxis_tickformat=",.0f",
                      title="Projected cash, next 45 days")
    st.plotly_chart(fig, width="stretch")
    st.caption(
        "Opening balance + detected recurring income − detected recurring bills − average daily "
        "variable spend. Recurring streams are found by cadence (weekly, biweekly, monthly) in "
        "`int_recurring_cash_flows`, not hand-entered."
    )
    streams = q("""select display_name as stream, category, cadence_days as every_days,
                          forecast_amount as amount, next_expected_date as next_date
                   from intermediate.int_recurring_cash_flows where is_active
                   order by direction desc, amount""")
    st.dataframe(streams, hide_index=True, width="stretch",
                 column_config={"amount": st.column_config.NumberColumn(format="$%.2f"),
                                "next_date": st.column_config.DateColumn(format="MMM D, YYYY")})

# --- Spending ----------------------------------------------------------------------

with tabs[1]:
    kinds = list(theme.SPEND_KIND_COLORS)
    monthly = q("""select date_trunc('month', posted)::date as month, spend_kind,
                          -sum(amount) as spent
                   from marts.fct_transaction
                   where amount < 0 and spend_kind <> 'Other'
                     and posted >= date_trunc('month', current_date) - interval 12 month
                   group by all order by 1""")
    fig = go.Figure()
    for kind in kinds:
        d = monthly[monthly.spend_kind == kind]
        if d.empty:
            continue
        fig.add_trace(go.Bar(x=d.month, y=d.spent, name=kind, marker_color=theme.SPEND_KIND_COLORS[kind],
                             marker_line=dict(color="#FFFFFF", width=2),
                             hovertemplate=f"{kind}<br>%{{x|%b %Y}}: $%{{y:,.0f}}<extra></extra>"))
    fig.update_layout(template=theme.TEMPLATE, barmode="stack", bargap=0.35, height=400,
                      yaxis_tickprefix="$", yaxis_tickformat=",.0f",
                      legend=dict(y=1.0, traceorder="normal"), margin=dict(t=90),
                      title=dict(text="Monthly spending by kind (last 12 months; the current month is partial)",
                                 y=0.97, yanchor="top"))
    st.plotly_chart(fig, width="stretch")

    groups = q("""select spend_group, spend_kind, count(*) as transactions, -sum(amount) as spent
                  from marts.fct_transaction
                  where amount < 0 and spend_kind <> 'Other' and posted >= current_date - 90
                  group by all order by spent desc limit 12""")
    groups = groups.iloc[::-1]
    fig = go.Figure(go.Bar(
        x=groups.spent, y=groups.spend_group, orientation="h",
        marker_color=[theme.SPEND_KIND_COLORS[k] for k in groups.spend_kind],
        text=[money(v) for v in groups.spent], textposition="outside",
        textfont=dict(color=theme.MUTED), cliponaxis=False,
        customdata=groups[["spend_kind", "transactions"]],
        hovertemplate="%{y} (%{customdata[0]})<br>$%{x:,.0f} across %{customdata[1]} transactions<extra></extra>",
    ))
    fig.update_layout(template=theme.TEMPLATE, height=420, bargap=0.3, xaxis_visible=False,
                      title="Top spend groups, last 90 days (color = kind, as above)")
    st.plotly_chart(fig, width="stretch")
    st.caption(
        "Plaid's categories are mapped to one budget vocabulary, then split into spend groups and "
        "kinds (Bill / Need / Want / Warning sign) by seed crosswalks. Card payments and transfers "
        "between accounts are excluded so nothing is counted twice."
    )

# --- Bills -------------------------------------------------------------------------

with tabs[2]:
    bills = q("""select b.due_date, b.bill, b.budget_category, b.expected_amount, b.paid_amount,
                        case when b.paid_amount >= b.expected_amount * 0.95 then 'Paid'
                             when b.due_date > current_date then 'Upcoming'
                             else 'Check' end as status
                 from marts.fct_bill_schedule b
                 join marts.dim_pay_period p using (pay_period_key)
                 where p.status in ('current', 'past')
                   and b.pay_period_key >= (select max(pay_period_key) from marts.dim_pay_period
                                            where status = 'past')
                 order by due_date""")
    st.subheader("Bills this pay period and last")
    st.dataframe(bills, hide_index=True, width="stretch",
                 column_config={"due_date": st.column_config.DateColumn(format="MMM D, YYYY"),
                                "expected_amount": st.column_config.NumberColumn(format="$%.2f"),
                                "paid_amount": st.column_config.NumberColumn(format="$%.2f")})
    st.caption("Each bill lands in the pay period it falls due in; paid amounts are matched from "
               "the transaction feed, so a missed or short payment shows up on its own.")

# --- Debt --------------------------------------------------------------------------

with tabs[3]:
    debt = q("""select account_name, liability_type, current_balance, credit_limit, utilization,
                       coalesce(purchase_apr, interest_rate) as rate_pct, minimum_payment_amount,
                       next_payment_due_date, expected_payoff_date
                from marts.fct_liability order by current_balance desc""")
    st.dataframe(debt, hide_index=True, width="stretch",
                 column_config={
                     "current_balance": st.column_config.NumberColumn(format="$%.2f"),
                     "credit_limit": st.column_config.NumberColumn(format="$%.0f"),
                     "utilization": st.column_config.NumberColumn(format="percent"),
                     "minimum_payment_amount": st.column_config.NumberColumn(format="$%.2f"),
                     "next_payment_due_date": st.column_config.DateColumn(format="MMM D, YYYY"),
                     "expected_payoff_date": st.column_config.DateColumn(format="MMM D, YYYY"),
                 })
    st.caption("Balances and limits come from the account snapshot; APR, rates and due dates from "
               "Plaid Liabilities' raw JSON, parsed in `stg_plaid__liabilities`.")

# --- Pipeline & data quality ---------------------------------------------------------

with tabs[4]:
    dq = q("""select
        (select count(*) from raw.plaid_transactions) as raw_rows,
        (select count(*) from raw.plaid_transactions where pending) as pending_rows,
        (select count(*) - count(distinct transaction_id) from raw.plaid_transactions where not pending) as superseded_versions,
        (select count(*) from raw.plaid_removed_transactions) as removed,
        (select count(*) from staging.stg_plaid__transactions) as clean_rows""").iloc[0]
    st.subheader("What the staging layer cleans up")
    a, b, c, d, e = st.columns(5)
    a.metric("Raw Plaid rows", f"{dq.raw_rows:,}")
    b.metric("Pending, replaced by posted", f"{dq.pending_rows:,}")
    c.metric("Older versions of edited rows", f"{dq.superseded_versions:,}")
    d.metric("Removed by Plaid", f"{dq.removed:,}")
    e.metric("Clean transactions", f"{dq.clean_rows:,}")
    st.caption("Counted once, a pending charge and its posted version double the spend. "
               "`stg_plaid__transactions` keeps the newest version of each id, drops pending rows "
               "that a posted row replaced, and drops ids Plaid reported as removed.")

    st.subheader("This build")
    s = result.dbt_status
    x, y, z = st.columns(3)
    x.metric("Tests passed", f"{s.get('pass', 0)}", help="not_null, unique, accepted_values on every layer")
    y.metric("Models and seeds built", f"{s.get('success', 0)}")
    z.metric("Failures", f"{s.get('fail', 0) + s.get('error', 0)}")
    st.caption(f"Raw rows generated: " + ", ".join(f"`raw.{k}` {v:,}" for k, v in result.raw_counts.items()))

# --- Architecture --------------------------------------------------------------------

with tabs[5]:
    st.subheader("How the production system is built")
    st.markdown("""
| Layer | Production | In this demo |
|---|---|---|
| **Ingest** | Plaid (banks, cards, liabilities, investments); statement PDFs via an asset-triggered Airflow DAG; credit report reviews from all three bureaus | Synthetic Plaid tables, same columns as the loader |
| **Warehouse** | dbt on MotherDuck: staging → intermediate → marts, tested at every layer | The same dbt models on local DuckDB |
| **Research at scale** | Databricks (serverless PySpark, Unity Catalog): every SEC EDGAR filing, 14M+ facts from 14,500+ companies, into 240K quarters of point-in-time fundamentals for 4,800+ tickers | Not included (public data, runs in Databricks) |
| **AI agents** | Claude agents call warehouse tools through an MCP server: spending Q&A, year planning, and an invest analyst gated on savings readiness | Not included |
| **App** | Streamlit: paycheck budget, year plan, cash forecast, credit, investing | This page |

**Design choices worth a look in the code**
- Amount sign is normalized once, in `int_transactions_categorized`; every model downstream reads it the same way.
- Recurring bills and paychecks are *detected* from cadence and regularity, not hand-entered, so the forecast keeps up when a bill changes.
- The forecast and safe-to-spend are views, so "today" is the day you look, not the day dbt ran.
- The synthetic generator includes Plaid's sync quirks (pending → posted, edits, removals) so the cleanup logic is tested against them.
""")
    st.caption("Source: github.com/ericbrown379/homebook-demo")
