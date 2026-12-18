"""Compare the Snowflake build with the DuckDB warehouse, field by field, and write the evidence.

Runs snowflake/reconcile.sql on Snowflake and the same keys on DuckDB
(bigquery/reconcile_duckdb.py), then adds what the run used from Snowflake's own
query and metering history.

Usage (run from dbt/, after `dbt build` on both targets):
    python ../snowflake/reconcile_snowflake.py --warehouse target/radar.duckdb \
        --data ../data --run-results <snowflake target>/run_results.json \
        --load ../snowflake/evidence/load.json --out ../snowflake/evidence/<date>.json
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
from decimal import Decimal
from pathlib import Path

import duckdb
import snowflake.connector

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "bigquery"))
from reconcile_duckdb import QUERY as DUCKDB_QUERY


def snowflake_result(cur) -> tuple[dict, str]:
    cur.execute((HERE / "reconcile.sql").read_text())
    names = [c[0].lower() for c in cur.description]
    row = dict(zip(names, cur.fetchone()))
    # Snowflake returns NUMBER results as Decimal; compare them as plain integers.
    return {
        k: int(v) if isinstance(v, Decimal) else v for k, v in row.items()
    }, cur.sfqid


def duckdb_result(warehouse: str, data: Path) -> dict:
    con = duckdb.connect(warehouse, read_only=True)
    cursor = con.execute(DUCKDB_QUERY)
    names = [c[0] for c in cursor.description]
    result = dict(zip(names, cursor.fetchone()))
    raw = {
        "raw_submission_rows": con.execute(
            f"SELECT count(*) FROM read_parquet('{data}/parquet/sub/*/data.parquet')"
        ).fetchone()[0],
        "raw_number_rows": con.execute(
            f"SELECT count(*) FROM read_parquet('{data}/parquet/num/*/data.parquet')"
        ).fetchone()[0],
        "staged_number_rows": con.execute(
            "SELECT count(*) FROM stg_sec__numbers"
        ).fetchone()[0],
    }
    return {
        k: int(v) if isinstance(v, int) else v for k, v in {**raw, **result}.items()
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--data", required=True)
    parser.add_argument("--run-results", required=True)
    parser.add_argument("--load", required=True)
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
    cloud, reconcile_qid = snowflake_result(cur)
    local = duckdb_result(args.warehouse, Path(args.data))
    fields = list(local)
    matching = [k for k in fields if str(local[k]) == str(cloud.get(k))]

    run_results = json.loads(Path(args.run_results).read_text())
    nodes = [
        {
            "node": r["unique_id"].split(".", 2)[-1],
            "status": r["status"],
            "seconds": round(r["execution_time"], 2),
            "rows": (r.get("adapter_response") or {}).get("rows_affected"),
            "query_id": (r.get("adapter_response") or {}).get("query_id"),
        }
        for r in run_results["results"]
    ]
    load = json.loads(Path(args.load).read_text())
    query_ids = (
        [s["query_id"] for s in load["steps"]]
        + [n["query_id"] for n in nodes if n["query_id"]]
        + [reconcile_qid]
    )

    history = cur.execute(
        "SELECT query_id, query_type, total_elapsed_time, bytes_scanned, rows_produced, warehouse_size, execution_status "
        "FROM TABLE(RADAR.INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(USER_NAME => CURRENT_USER(), RESULT_LIMIT => 10000)) "
        "WHERE start_time > DATEADD('day', -1, CURRENT_TIMESTAMP())"
    ).fetchall()
    by_id = {h[0]: h for h in history}
    used = [by_id[q] for q in query_ids if q in by_id]
    metering = cur.execute(
        "SELECT COALESCE(SUM(credits_used), 0), COALESCE(SUM(credits_used_compute), 0) "
        "FROM TABLE(RADAR.INFORMATION_SCHEMA.WAREHOUSE_METERING_HISTORY("
        "DATE_RANGE_START => DATEADD('day', -1, CURRENT_TIMESTAMP()), WAREHOUSE_NAME => 'RADAR_WH'))"
    ).fetchone()
    region, version = cur.execute(
        "SELECT CURRENT_REGION(), CURRENT_VERSION()"
    ).fetchone()

    evidence = {
        "run_date": dt.date.today().isoformat(),
        "where": {
            "warehouse": "Snowflake, 30-day free trial account (no payment method)",
            "region": region,
            "snowflake_version": version,
            "virtual_warehouse": "RADAR_WH, X-Small, auto-suspend 60 s, capped by a 5-credit resource monitor",
            "dbt": "dbt-core 1.12.8, dbt-snowflake, target `snowflake` in dbt/profiles.yml",
        },
        "fields_compared": len(fields),
        "fields_matching": len(matching),
        "mismatches": [k for k in fields if k not in matching],
        "duckdb": local,
        "snowflake": cloud,
        "load": {k: v for k, v in load.items() if k != "steps"},
        "dbt_build": {
            "elapsed_seconds": round(run_results["elapsed_time"], 2),
            "passed": sum(1 for n in nodes if n["status"] in ("success", "pass")),
            "total": len(nodes),
            "nodes": nodes,
        },
        "queries": {
            "count": len(used),
            "total_elapsed_seconds": round(sum(u[2] for u in used) / 1000, 1),
            "bytes_scanned": int(sum(u[3] or 0 for u in used)),
            "reconcile_query_id": reconcile_qid,
        },
        "credits_used_last_24h": {
            "total": float(metering[0]),
            "compute": float(metering[1]),
        },
    }
    Path(args.out).write_text(json.dumps(evidence, indent=2, default=str) + "\n")
    print(
        json.dumps(
            {
                k: evidence[k]
                for k in ("fields_compared", "fields_matching", "mismatches")
            },
            indent=2,
        )
    )
    print(
        json.dumps(evidence["queries"], indent=2),
        json.dumps(evidence["credits_used_last_24h"]),
    )


if __name__ == "__main__":
    main()
