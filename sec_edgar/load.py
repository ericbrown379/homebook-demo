"""Load the Databricks export into DuckDB as raw.sec_fundamentals_quarterly.

Run by refresh.sh after the Parquet folder is pulled to data/sec/ (git-ignored).
Replaces the table whole: the export is a full snapshot, not an increment.

Production Homebook loads the same table into MotherDuck; here it goes to the local
demo database (HOMEBOOK_DEMO_DB, default demo.duckdb).
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
EXPORT = ROOT / "data" / "sec" / "fundamentals_quarterly"
DB = Path(os.environ.get("HOMEBOOK_DEMO_DB", ROOT / "demo.duckdb"))


def main() -> None:
    files = sorted(EXPORT.glob("*.parquet"))
    if not files:
        raise SystemExit(f"No Parquet files in {EXPORT}: run refresh.sh first")
    with duckdb.connect(str(DB)) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
        conn.execute(
            "CREATE OR REPLACE TABLE raw.sec_fundamentals_quarterly AS "
            "SELECT * FROM read_parquet(?)",
            [[str(f) for f in files]],
        )
        rows, tickers, latest = conn.execute(
            "SELECT count(*), count(DISTINCT ticker), max(available_date) "
            "FROM raw.sec_fundamentals_quarterly"
        ).fetchone()
    print(f"raw.sec_fundamentals_quarterly in {DB}: {rows:,} rows, {tickers:,} tickers, "
          f"latest filing {latest}")


if __name__ == "__main__":
    main()
