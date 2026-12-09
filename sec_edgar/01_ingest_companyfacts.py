# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Ingest SEC companyfacts (bronze)
# MAGIC
# MAGIC Reads `companyfacts.zip` (one JSON file per SEC filer, every XBRL fact it has ever
# MAGIC reported) from a Unity Catalog volume and flattens it to one row per fact.
# MAGIC
# MAGIC Input (uploaded by `refresh.sh`): `/Volumes/<catalog>/<schema>/raw/companyfacts.zip`
# MAGIC and `company_tickers.json`.
# MAGIC Output: `<catalog>.<schema>.bronze_facts`, `<catalog>.<schema>.dim_ticker`.
# MAGIC
# MAGIC Serverless-safe: DataFrame API only (no RDDs, no `.cache()`).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "sec")
dbutils.widgets.dropdown("all_concepts", "false", ["false", "true"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
all_concepts = dbutils.widgets.get("all_concepts") == "true"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw")
RAW = f"/Volumes/{catalog}/{schema}/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repack the zip into gzip shards
# MAGIC A zip is one file, so Spark cannot split it. Extracting it into the volume as
# MAGIC ~18k small files took 40 minutes: every file is a separate write to object storage.
# MAGIC Instead, stream each company into one of `SHARDS` gzip files as a single line
# MAGIC (newline-delimited JSON). Few large sequential writes, done by parallel threads
# MAGIC (zlib releases the GIL); Spark then reads one task per shard.

# COMMAND ----------

import gzip
import shutil
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SHARDS = 64
zip_path = Path(RAW) / "companyfacts.zip"
out_dir = Path(RAW) / "companyfacts_ndjson"
if out_dir.exists():
    shutil.rmtree(out_dir)
out_dir.mkdir(parents=True)

# One-time cleanup of the old layout (18k files) from the first version of this notebook.
old_dir = Path(RAW) / "companyfacts"
if old_dir.exists():
    shutil.rmtree(old_dir)

with zipfile.ZipFile(zip_path) as z:
    names = sorted(n for n in z.namelist() if n.endswith(".json"))


def write_shard(i: int) -> int:
    count = 0
    # Each thread opens its own handle: ZipFile is not safe to share across threads.
    with zipfile.ZipFile(zip_path) as z, \
         gzip.open(out_dir / f"part-{i:03d}.json.gz", "wb", compresslevel=1) as out:
        for name in names[i::SHARDS]:
            raw = z.read(name).strip()
            if not raw:
                continue
            # JSON strings cannot hold a literal newline, so dropping them only removes
            # whitespace and makes the document one line.
            out.write(raw.replace(b"\r", b"").replace(b"\n", b""))
            out.write(b"\n")
            count += 1
    return count


with ThreadPoolExecutor(max_workers=8) as pool:
    written = sum(pool.map(write_shard, range(SHARDS)))
print(f"{written:,} filers in {SHARDS} shards (zip had {len(names):,})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Concepts kept
# MAGIC The gold notebook maps these to metrics. Set `all_concepts=true` to keep every
# MAGIC us-gaap and dei concept (much bigger table; good for practicing at scale).

# COMMAND ----------

from concept_map import CONCEPTS  # same folder, see concept_map.py

KEEP = sorted({c for _metric, _tax, c, _prio, _kind, _unit in CONCEPTS})

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

# One reported value. `start` is missing for instants (balance sheet), `frame` is
# SEC's pick of the one fact that best represents a calendar period (often null).
fact_t = T.StructType([
    T.StructField("start", T.StringType()),
    T.StructField("end", T.StringType()),
    T.StructField("val", T.DoubleType()),
    T.StructField("accn", T.StringType()),
    T.StructField("fy", T.IntegerType()),
    T.StructField("fp", T.StringType()),
    T.StructField("form", T.StringType()),
    T.StructField("filed", T.StringType()),
    T.StructField("frame", T.StringType()),
])
concept_t = T.StructType([
    T.StructField("label", T.StringType()),
    T.StructField("units", T.MapType(T.StringType(), T.ArrayType(fact_t))),
])
# facts: taxonomy -> concept -> {label, units: unit -> [fact]}. Maps, not structs:
# inferring a struct with thousands of concept names as fields is slow and fragile.
doc_t = T.StructType([
    T.StructField("cik", T.LongType()),
    T.StructField("entityName", T.StringType()),
    T.StructField("facts", T.MapType(T.StringType(), T.MapType(T.StringType(), concept_t))),
])

docs = (
    spark.read.text(f"{RAW}/companyfacts_ndjson/*.json.gz")  # one line = one company
    .select(F.from_json("value", doc_t).alias("d"))
    .select("d.*")
    .where(F.col("facts").isNotNull())
)

concepts = (
    docs.select("cik", "entityName", F.explode("facts").alias("taxonomy", "concepts"))
    .where(F.col("taxonomy").isin("us-gaap", "dei"))
    .select("cik", "entityName", "taxonomy", F.explode("concepts").alias("concept", "c"))
)
if not all_concepts:
    # Filter before exploding the fact arrays: that is where the row count blows up.
    concepts = concepts.where(F.col("concept").isin(KEEP))

bronze = (
    concepts.select(
        "cik", "entityName", "taxonomy", "concept",
        F.explode("c.units").alias("unit", "rows"),
    )
    .select("cik", "entityName", "taxonomy", "concept", "unit", F.explode("rows").alias("f"))
    .select(
        "cik",
        F.col("entityName").alias("entity_name"),
        "taxonomy",
        "concept",
        "unit",
        F.to_date("f.start").alias("period_start"),
        F.to_date("f.end").alias("period_end"),
        F.col("f.val").alias("value"),
        F.col("f.accn").alias("accession"),
        F.col("f.fy").alias("fiscal_year"),
        F.col("f.fp").alias("fiscal_period"),
        F.col("f.form").alias("form"),
        F.to_date("f.filed").alias("filed"),
        F.col("f.frame").alias("frame"),
    )
)

(bronze.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.bronze_facts"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ticker map
# MAGIC `company_tickers.json` is ~10k rows: plain Python is fine.

# COMMAND ----------

import json

with open(f"{RAW}/company_tickers.json") as fh:
    tickers = json.load(fh).values()
rows = [(int(t["cik_str"]), t["ticker"].upper(), t["title"]) for t in tickers]
(spark.createDataFrame(rows, "cik long, ticker string, title string")
    .write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.dim_ticker"))

display(spark.sql(f"""
    SELECT count(*) AS facts, count(DISTINCT cik) AS filers, max(filed) AS latest_filed
    FROM {catalog}.{schema}.bronze_facts
"""))
