"""Load the raw SEC rows into Snowflake, unchanged, one Parquet file per quarter.

Every column stays text, exactly as landed by radar/ingest.py, plus the quarter label
DuckDB reads from the folder name. dbt then builds everything from these two tables.

Usage (key-pair auth, see snowflake/README.md):
    SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=RADAR_DBT SNOWFLAKE_PRIVATE_KEY_PATH=... \
    python snowflake/load_raw.py --data data --work snowflake/upload --log snowflake/evidence/load.json
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import duckdb
import snowflake.connector

TABLES = {"sub": "submissions", "num": "numbers"}


def connect():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ.get("SNOWFLAKE_USER", "RADAR_DBT"),
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        role=os.environ.get("SNOWFLAKE_ROLE", "RADAR_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "RADAR_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "RADAR"),
        schema="SEC",
    )


def export_quarters(data: Path, work: Path) -> dict:
    """One Parquet per (file, quarter), with the quarter as a column."""
    con = duckdb.connect()
    files = {}
    for short in TABLES:
        files[short] = []
        for folder in sorted((data / "parquet" / short).glob("quarter=*")):
            quarter = folder.name.split("=", 1)[1]
            out = work / short / f"{quarter}.parquet"
            out.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"COPY (SELECT *, '{quarter}' AS quarter FROM read_parquet('{folder / 'data.parquet'}')) "
                f"TO '{out}' (FORMAT parquet, COMPRESSION zstd)"
            )
            rows = con.execute(
                f"SELECT count(*) FROM read_parquet('{out}')"
            ).fetchone()[0]
            files[short].append({"quarter": quarter, "file": out.name, "rows": rows})
    return files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data")
    parser.add_argument("--work", default="snowflake/upload")
    parser.add_argument("--log", default="snowflake/evidence/load.json")
    args = parser.parse_args()
    data, work = Path(args.data), Path(args.work)

    files = export_quarters(data, work)
    columns = {
        short: [
            c[0]
            for c in duckdb.sql(
                f"DESCRIBE SELECT * FROM read_parquet('{work / short / files[short][0]['file']}')"
            ).fetchall()
        ]
        for short in TABLES
    }

    sf = connect()
    cur = sf.cursor()
    log = {"steps": []}

    def run(step, sql):
        cur.execute(sql)
        log["steps"].append({"step": step, "query_id": cur.sfqid})
        return cur.fetchall()

    run(
        "create stage",
        "CREATE OR REPLACE STAGE raw_stage FILE_FORMAT = (TYPE = PARQUET)",
    )
    for short, table in TABLES.items():
        cols = ", ".join(f"{c} VARCHAR" for c in columns[short])
        run(f"create {table}", f"CREATE OR REPLACE TABLE {table} ({cols})")
        run(
            f"put {short} files",
            f"PUT 'file://{(work / short).resolve()}/*.parquet' @raw_stage/{short}/ "
            "AUTO_COMPRESS = FALSE OVERWRITE = TRUE PARALLEL = 8",
        )
        result = run(
            f"copy into {table}",
            f"COPY INTO {table} FROM @raw_stage/{short}/ "
            "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT",
        )
        loaded = {
            Path(r[0]).stem: r[3] for r in result
        }  # file, status, rows_parsed, rows_loaded
        for item in files[short]:
            item["rows_loaded"] = loaded.get(Path(item["file"]).stem)
        count = run(f"count {table}", f"SELECT count(*) FROM {table}")[0][0]
        expected = sum(item["rows"] for item in files[short])
        log[table] = {
            "files": files[short],
            "rows_in_files": expected,
            "rows_in_table": count,
        }
        if count != expected:
            raise SystemExit(
                f"{table}: {count} rows in Snowflake, {expected} in the files"
            )

    Path(args.log).parent.mkdir(parents=True, exist_ok=True)
    Path(args.log).write_text(json.dumps(log, indent=2) + "\n")
    print(json.dumps({t: log[t]["rows_in_table"] for t in TABLES.values()}, indent=2))


if __name__ == "__main__":
    main()
