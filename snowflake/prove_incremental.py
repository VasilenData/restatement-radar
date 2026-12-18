"""Prove the incremental model on Snowflake: older quarters first, newest added incrementally,
then compared with the full build (schema ANALYTICS) row for row, both directions.

The raw tables are backed up with a zero-copy clone, trimmed to the older quarters for the
first run, and restored from the clone for the incremental run. Run from dbt/.

Usage: python ../snowflake/prove_incremental.py --out ../snowflake/evidence/incremental.json
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

import snowflake.connector

INC_SCHEMA = "ANALYTICS_INC"
COLUMNS = "fact_key, version_no, adsh, amount, previous_amount, previous_adsh"


def dbt(args):
    env = {**os.environ, "SNOWFLAKE_SCHEMA": INC_SCHEMA}
    start = time.time()
    r = subprocess.run(
        [
            "dbt",
            *args,
            "--profiles-dir",
            ".",
            "--target",
            "snowflake",
            "--target-path",
            "/tmp/radar_sf_inc_target",
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if r.returncode:
        raise SystemExit(r.stdout[-3000:])
    return round(time.time() - start, 1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    sf = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ.get("SNOWFLAKE_USER", "RADAR_DBT"),
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        role=os.environ.get("SNOWFLAKE_ROLE", "RADAR_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "RADAR_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "RADAR"),
    )
    cur = sf.cursor()
    q = lambda sql: cur.execute(sql).fetchall()

    quarters = [r[0] for r in q("SELECT DISTINCT quarter FROM sec.numbers ORDER BY 1")]
    older, newest = quarters[:-1], quarters[-1]
    before = q(
        "SELECT (SELECT count(*) FROM sec.submissions), (SELECT count(*) FROM sec.numbers)"
    )[0]

    q(
        "CREATE OR REPLACE SCHEMA sec_full CLONE sec"
    )  # zero-copy backup of the raw tables
    q(f"DROP SCHEMA IF EXISTS {INC_SCHEMA}")
    try:
        for table in ("submissions", "numbers"):
            q(f"DELETE FROM sec.{table} WHERE quarter = '{newest}'")
        first = dbt(["run", "--select", "+fct_fact_versions"])
    finally:
        for table in ("submissions", "numbers"):
            q(f"CREATE OR REPLACE TABLE sec.{table} CLONE sec_full.{table}")
    after = q(
        "SELECT (SELECT count(*) FROM sec.submissions), (SELECT count(*) FROM sec.numbers)"
    )[0]
    if after != before:
        raise SystemExit(f"raw tables not restored: {after} != {before}")
    second = dbt(
        ["run", "--select", "+fct_fact_versions"]
    )  # incremental: adds the newest quarter

    inc = f"{INC_SCHEMA}.fct_fact_versions"
    full = "analytics.fct_fact_versions"
    rows_inc, rows_full = q(
        f"SELECT (SELECT count(*) FROM {inc}), (SELECT count(*) FROM {full})"
    )[0]
    only_inc = q(
        f"SELECT count(*) FROM (SELECT {COLUMNS} FROM {inc} EXCEPT SELECT {COLUMNS} FROM {full})"
    )[0][0]
    only_full = q(
        f"SELECT count(*) FROM (SELECT {COLUMNS} FROM {full} EXCEPT SELECT {COLUMNS} FROM {inc})"
    )[0][0]
    hashes = q(
        f"SELECT (SELECT HASH_AGG({COLUMNS}) FROM {inc}), (SELECT HASH_AGG({COLUMNS}) FROM {full})"
    )[0]

    q("DROP SCHEMA sec_full")
    q(f"DROP SCHEMA {INC_SCHEMA}")
    result = {
        "quarters_initial": older,
        "quarter_added": newest,
        "first_run_seconds": first,
        "incremental_run_seconds": second,
        "raw_rows_restored": {"submissions": after[0], "numbers": after[1]},
        "incremental": {"rows": rows_inc, "hash_agg": str(hashes[0])},
        "full_build": {"rows": rows_full, "hash_agg": str(hashes[1])},
        "rows_only_in_incremental": only_inc,
        "rows_only_in_full": only_full,
        "identical": rows_inc == rows_full
        and only_inc == 0
        and only_full == 0
        and hashes[0] == hashes[1],
    }
    Path(args.out).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
