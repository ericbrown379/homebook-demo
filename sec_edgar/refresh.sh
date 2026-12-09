#!/usr/bin/env bash
# Weekly SEC fundamentals refresh: SEC -> Databricks volume -> job -> data/sec/ -> warehouse.
#
# Needs: the Databricks CLI, authenticated (`databricks auth login`), and:
#   SEC_USER_AGENT  "Your Name you@example.com"  (SEC fair-access rule: declare who you are)
#   SEC_JOB_ID      the Databricks job that runs 01 then 02
# Optional: SEC_CATALOG (default workspace), SEC_SCHEMA (default sec),
#           PYTHON (default .venv/bin/python), HOMEBOOK_DEMO_DB (default demo.duckdb)
set -euo pipefail

: "${SEC_USER_AGENT:?set SEC_USER_AGENT to 'Your Name your@email' (SEC requires it)}"
: "${SEC_JOB_ID:?set SEC_JOB_ID to the Databricks job id}"
CATALOG="${SEC_CATALOG:-workspace}"
SCHEMA="${SEC_SCHEMA:-sec}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VOL="dbfs:/Volumes/$CATALOG/$SCHEMA"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

echo "1/4 download from SEC"
curl -fsSL --retry 3 -A "$SEC_USER_AGENT" -o "$TMP/companyfacts.zip" \
  https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip
curl -fsSL --retry 3 -A "$SEC_USER_AGENT" -o "$TMP/company_tickers.json" \
  https://www.sec.gov/files/company_tickers.json

echo "2/4 upload to $VOL/raw"
# First run only: the volume must exist before the upload. Both fail harmlessly if it does.
databricks schemas create "$SCHEMA" "$CATALOG" >/dev/null 2>&1 || true
databricks volumes create "$CATALOG" "$SCHEMA" raw MANAGED >/dev/null 2>&1 || true
databricks fs cp --overwrite "$TMP/companyfacts.zip" "$VOL/raw/companyfacts.zip"
databricks fs cp --overwrite "$TMP/company_tickers.json" "$VOL/raw/company_tickers.json"

echo "3/4 run job $SEC_JOB_ID (waits for it to finish)"
# The CLI stops waiting after 20 minutes by default; the first run takes longer.
databricks jobs run-now "$SEC_JOB_ID" --timeout 2h

echo "4/4 pull export and load the warehouse"
rm -rf "$ROOT/data/sec/fundamentals_quarterly"
mkdir -p "$ROOT/data/sec"
databricks fs cp --recursive --overwrite \
  "$VOL/export/fundamentals_quarterly" "$ROOT/data/sec/fundamentals_quarterly"
"${PYTHON:-$ROOT/.venv/bin/python}" "$ROOT/sec_edgar/load.py"
