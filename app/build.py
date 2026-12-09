"""Build the demo warehouse: synthetic raw data, then `dbt build` on top of it.

Runs once per app process per day (the Streamlit cache handles that), so the
data always ends yesterday and the forecast always looks forward from today.

dbt runs in a subprocess: dbt-duckdb keeps a read-write connection open in
the process that invoked it, which would block the app's read-only reads.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "dbt"


@dataclass
class BuildResult:
    db_path: Path
    raw_counts: dict[str, int]
    dbt_status: Counter          # e.g. {"pass": 35, "success": 18}
    dbt_ok: bool
    errors: list[str]


def dbt_executable() -> str:
    local = Path(sys.executable).parent / "dbt"
    return str(local) if local.exists() else (shutil.which("dbt") or "dbt")


def build(seed: int = 42) -> BuildResult:
    from synthetic.generate import generate

    work = Path(tempfile.mkdtemp(prefix="homebook-demo-"))
    db_path = work / "demo.duckdb"
    raw_counts = generate(db_path, seed=seed)

    env = {**os.environ, "HOMEBOOK_DEMO_DB": str(db_path),
           "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    target = work / "target"
    proc = subprocess.run(
        [dbt_executable(), "build",
         "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
         "--target-path", str(target), "--log-path", str(work / "logs")],
        env=env, capture_output=True, text=True, timeout=600,
    )

    status: Counter = Counter()
    errors: list[str] = []
    results_file = target / "run_results.json"
    if results_file.exists():
        for r in json.loads(results_file.read_text())["results"]:
            status[r["status"]] += 1
            if r["status"] in ("error", "fail"):
                errors.append(f"{r['unique_id']}: {r.get('message')}")
    if proc.returncode != 0 and not errors:
        errors.append((proc.stdout + proc.stderr)[-2000:])
    return BuildResult(db_path, raw_counts, status, proc.returncode == 0, errors)
