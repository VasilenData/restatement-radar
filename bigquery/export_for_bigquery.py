"""Write the two BigQuery upload inputs from a built DuckDB warehouse.

raw_submissions: SEC sub.txt columns the models read, all 7 quarters, unchanged strings.
staged_numbers:  output of the stg_sec__numbers view (typed, filtered), split into
                 files under the console's 100 MB local-upload limit.

Usage: python bigquery/export_for_bigquery.py --warehouse dbt/target/radar.duckdb \
           --data data --out bigquery/upload
"""

import argparse
import hashlib
import json
from pathlib import Path

import duckdb

SUB_COLUMNS = "adsh, cik, name, form, filed, accepted, period, fy, fp, prevrpt, quarter"
NUM_COLUMNS = "adsh, tag, period_end, duration_quarters, amount"
LIMIT_BYTES = 95 * 1024 * 1024


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", required=True)
    parser.add_argument(
        "--data", required=True, help="folder holding parquet/sub/quarter=*/"
    )
    parser.add_argument("--out", required=True)
    parser.add_argument(
        "--files", type=int, default=1, help="staged_numbers file count"
    )
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=False)
    con = duckdb.connect(args.warehouse, read_only=True)
    files = []

    sub_glob = str(Path(args.data) / "parquet" / "sub" / "*" / "data.parquet")
    sub_path = out / "raw_submissions.parquet"
    con.execute(
        f"COPY (SELECT {SUB_COLUMNS} FROM read_parquet('{sub_glob}', hive_partitioning = true) "
        f"ORDER BY quarter, adsh) TO '{sub_path}' (FORMAT parquet, COMPRESSION zstd)"
    )
    files.append(sub_path)

    # Split by source quarter so every row lands in exactly one file.
    quarters = [
        row[0]
        for row in con.execute(
            "SELECT DISTINCT source_quarter FROM stg_sec__numbers ORDER BY 1"
        ).fetchall()
    ]
    size = -(-len(quarters) // args.files)
    for index in range(args.files):
        chunk = quarters[index * size : (index + 1) * size]
        if not chunk:
            continue
        listed = ", ".join(f"'{quarter}'" for quarter in chunk)
        path = out / f"staged_numbers_{index + 1}.parquet"
        con.execute(
            f"COPY (SELECT {NUM_COLUMNS} FROM stg_sec__numbers WHERE source_quarter IN ({listed}) "
            f"ORDER BY adsh, tag, period_end, duration_quarters, amount) "
            f"TO '{path}' (FORMAT parquet, COMPRESSION zstd)"
        )
        files.append(path)

    manifest = []
    for path in files:
        rows = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
        bytes_ = path.stat().st_size
        if bytes_ > LIMIT_BYTES:
            raise SystemExit(f"{path.name} is {bytes_} bytes; raise --files")
        manifest.append(
            {"file": path.name, "rows": rows, "bytes": bytes_, "sha256": sha256(path)}
        )
    staged_total = sum(
        item["rows"] for item in manifest if item["file"].startswith("staged_numbers")
    )
    expected = con.execute("SELECT count(*) FROM stg_sec__numbers").fetchone()[0]
    if staged_total != expected:
        raise SystemExit(f"split lost rows: {staged_total} != {expected}")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
