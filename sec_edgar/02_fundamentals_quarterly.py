# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Fundamentals per quarter (silver, gold, export)
# MAGIC
# MAGIC `bronze_facts` -> one row per (ticker, fiscal quarter end) with trailing-twelve-month
# MAGIC flows, period-end balance sheet, ratios, and per-share values.
# MAGIC
# MAGIC Price-based ratios (P/E, P/B, P/S, EV/EBITDA, yields) are NOT computed here: Homebook
# MAGIC has the prices (Alpha Vantage monthly), so it multiplies the per-share values locally.
# MAGIC
# MAGIC `available_date` is the filing date of the newest filing a row uses: the day the market
# MAGIC could have known it. Backtests must join on it, not on `period_end`, to avoid
# MAGIC look-ahead. Values are as first reported (point in time), not later restatements.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "sec")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
T_ = f"{catalog}.{schema}"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {T_}.export")

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

from concept_map import CONCEPTS

cmap = spark.createDataFrame(
    CONCEPTS, "metric string, taxonomy string, concept string, priority int, kind string, unit string"
)
facts = spark.table(f"{T_}.bronze_facts").join(cmap, ["taxonomy", "concept", "unit"])

FLOW_METRICS = sorted({m for m, _t, _c, _p, k, _u in CONCEPTS if k == "flow"})
INSTANT_METRICS = sorted(
    {m for m, _t, _c, _p, k, _u in CONCEPTS if k == "instant" and m != "shares_outstanding"}
)


def first_reported(df, keys):
    """One row per key: best-priority concept, then the earliest filing (point in time)."""
    w = Window.partitionBy(*keys).orderBy("priority", "filed")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: quarterly flows
# MAGIC 10-Qs report quarters; the 10-K reports only the full year. So Q4 = FY - (Q1 + Q2 + Q3).

# COMMAND ----------

flows = first_reported(
    facts.where("kind = 'flow' AND period_start IS NOT NULL")
         .withColumn("days", F.datediff("period_end", "period_start")),
    ["cik", "metric", "period_start", "period_end"],
)
cols = ["cik", "metric", "period_start", "period_end", "value", "filed"]
quarters = flows.where("days BETWEEN 80 AND 100").select(*cols)
years = flows.where("days BETWEEN 350 AND 380").select(*cols)

y, q = years.alias("y"), quarters.alias("q")
q4 = (
    y.join(q, (F.col("y.cik") == F.col("q.cik")) & (F.col("y.metric") == F.col("q.metric"))
              & (F.col("q.period_start") >= F.col("y.period_start"))
              & (F.col("q.period_end") < F.col("y.period_end")))
    .groupBy("y.cik", "y.metric", "y.period_end", "y.value", "y.filed")
    .agg(F.sum("q.value").alias("q123"), F.count("*").alias("n"), F.max("q.period_end").alias("q3_end"))
    .where("n = 3")
    .select("cik", "metric", F.date_add("q3_end", 1).alias("period_start"), "period_end",
            (F.col("value") - F.col("q123")).alias("value"), "filed")
)
# Use a derived Q4 only where the company did not report that quarter itself.
q4 = q4.join(quarters, ["cik", "metric", "period_end"], "left_anti")
quarters = quarters.unionByName(q4)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: trailing twelve months
# MAGIC Rolling sum of 4 quarters, kept only when the 4 quarters are contiguous (~1 year).

# COMMAND ----------

w4 = Window.partitionBy("cik", "metric").orderBy("period_end").rowsBetween(-3, 0)
ttm = (
    quarters
    .withColumn("ttm", F.sum("value").over(w4))
    .withColumn("n", F.count("*").over(w4))
    .withColumn("span_start", F.min("period_start").over(w4))
    .withColumn("ttm_filed", F.max("filed").over(w4))
    .where("n = 4 AND datediff(period_end, span_start) BETWEEN 350 AND 380")
)
flows_wide = (
    ttm.groupBy("cik", "period_end").pivot("metric", FLOW_METRICS).agg(F.first("ttm"))
    .join(ttm.groupBy("cik", "period_end").agg(F.max("ttm_filed").alias("flows_filed")),
          ["cik", "period_end"])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: balance sheet at quarter end, shares as of the cover date

# COMMAND ----------

inst = first_reported(facts.where("kind = 'instant'"), ["cik", "metric", "period_end"])
bs_wide = (
    inst.where("metric != 'shares_outstanding'")
    .groupBy("cik", "period_end").pivot("metric", INSTANT_METRICS).agg(F.first("value"))
    .join(inst.groupBy("cik", "period_end").agg(F.max("filed").alias("bs_filed")),
          ["cik", "period_end"])
)

# Cover-page shares are dated a few weeks after the period end: take the first one
# within 100 days after it. Wider than that picks up the NEXT filing's cover date
# (look-ahead). Its filing date also counts toward available_date.
shares = inst.where("metric = 'shares_outstanding'").select(
    "cik", F.col("period_end").alias("shares_date"), F.col("value").alias("shares_outstanding"),
    F.col("filed").alias("shares_filed"))
ws = Window.partitionBy("cik", "period_end").orderBy("shares_date")
shares_at = (
    flows_wide.select("cik", "period_end")
    .join(shares, "cik")
    .where("shares_date BETWEEN period_end AND date_add(period_end, 100)")
    .withColumn("_rn", F.row_number().over(ws)).where("_rn = 1")
    .select("cik", "period_end", "shares_outstanding", "shares_filed")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: ratios and per-share values

# COMMAND ----------

def div(a, b):
    return F.when(F.col(b) != 0, F.col(a) / F.col(b))

# By ticker too: one CIK can have several share classes (GOOG, GOOGL) after the join.
wy = Window.partitionBy("cik", "ticker").orderBy("period_end")
gold = (
    flows_wide.join(bs_wide, ["cik", "period_end"], "left")
    .join(shares_at, ["cik", "period_end"], "left")
    .join(spark.table(f"{T_}.dim_ticker"), "cik")
    .withColumn("available_date", F.greatest("flows_filed", "bs_filed", "shares_filed"))
    .withColumn("total_debt",
                F.coalesce("long_term_debt", F.lit(0)) + F.coalesce("short_term_debt", F.lit(0)))
    .withColumn("free_cash_flow", F.col("operating_cash_flow") - F.coalesce("capex", F.lit(0)))
    .withColumn("ebitda", F.col("operating_income") + F.col("depreciation_amortization"))
    .withColumn("gross_margin", div("gross_profit", "revenue"))
    .withColumn("operating_margin", div("operating_income", "revenue"))
    .withColumn("net_margin", div("net_income", "revenue"))
    .withColumn("return_on_equity", div("net_income", "equity"))
    .withColumn("return_on_assets", div("net_income", "assets"))
    .withColumn("current_ratio", div("current_assets", "current_liabilities"))
    .withColumn("quick_ratio",
                F.when(F.col("current_liabilities") != 0,
                       (F.col("current_assets") - F.coalesce("inventory", F.lit(0)))
                       / F.col("current_liabilities")))
    .withColumn("cash_ratio", div("cash", "current_liabilities"))
    .withColumn("debt_to_equity", div("total_debt", "equity"))
    .withColumn("interest_coverage", div("operating_income", "interest_expense"))
    .withColumn("ocf_to_sales", div("operating_cash_flow", "revenue"))
    .withColumn("eps_ttm", div("net_income", "shares_outstanding"))
    .withColumn("book_per_share", div("equity", "shares_outstanding"))
    .withColumn("sales_per_share", div("revenue", "shares_outstanding"))
    .withColumn("fcf_per_share", div("free_cash_flow", "shares_outstanding"))
    .withColumn("ebitda_per_share", div("ebitda", "shares_outstanding"))
    .withColumn("net_debt_per_share",
                F.when(F.col("shares_outstanding") != 0,
                       (F.col("total_debt") - F.coalesce("cash", F.lit(0))) / F.col("shares_outstanding")))
    # Year-over-year growth: the row 4 quarters back, only if it really is ~1 year back.
    .withColumn("_prev_end", F.lag("period_end", 4).over(wy))
    .withColumn("_prev_rev", F.lag("revenue", 4).over(wy))
    .withColumn("revenue_growth_yoy",
                F.when((F.datediff("period_end", "_prev_end").between(350, 380))
                       & (F.col("_prev_rev") > 0),
                       F.col("revenue") / F.col("_prev_rev") - 1))
    .drop("_prev_end", "_prev_rev", "flows_filed", "bs_filed", "shares_filed")
)

(gold.write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{T_}.gold_fundamentals_quarterly"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export for Homebook
# MAGIC Small (roughly a few hundred thousand rows): one Parquet folder, pulled down by `refresh.sh`.

# COMMAND ----------

(spark.table(f"{T_}.gold_fundamentals_quarterly")
     .repartition(1)
     .write.mode("overwrite")
     .parquet(f"/Volumes/{catalog}/{schema}/export/fundamentals_quarterly"))

display(spark.sql(f"""
    SELECT ticker, period_end, available_date, revenue, net_margin, return_on_equity, eps_ttm
    FROM {T_}.gold_fundamentals_quarterly
    WHERE ticker IN ('AAPL', 'MSFT', 'JPM')
    ORDER BY ticker, period_end DESC
"""))
