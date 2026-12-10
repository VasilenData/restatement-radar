"""Prove an incremental build equals a full rebuild.

Builds the warehouse from all quarters except the newest, then adds the newest quarter
incrementally, and compares fct_fact_versions with a clean full build row for row.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]


def dbt(args, data: Path, db: Path):
    env = {**os.environ, "RADAR_DATA": str(data), "RADAR_DB": str(db)}
    r = subprocess.run(
        [
            "dbt",
            *args,
            "--profiles-dir",
            ".",
            "--target-path",
            str(db.parent / "target"),
        ],
        cwd=ROOT / "dbt",
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    if r.returncode:
        raise RuntimeError(r.stdout[-3000:])


def table_digest(db: Path) -> tuple[int, str]:
    con = duckdb.connect(str(db), read_only=True)
    n, h = (
        con.sql("""select count(*), md5(string_agg(md5(concat_ws('|', fact_key, version_no, adsh, amount,
                        previous_amount, previous_adsh)), '' order by fact_key, version_no))
                      from fct_fact_versions""").fetchone()
    )
    return n, h


def main(data_dir: str = "data") -> int:
    data = (ROOT / data_dir).resolve()
    quarters = sorted(
        p.name.split("=")[1] for p in (data / "parquet" / "num").iterdir()
    )
    older, newest = quarters[:-1], quarters[-1]
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        partial = tmp / "partial"
        for kind in ("num", "sub"):
            for q in older:
                dst = partial / "parquet" / kind / f"quarter={q}"
                dst.mkdir(parents=True)
                (dst / "data.parquet").symlink_to(
                    data / "parquet" / kind / f"quarter={q}" / "data.parquet"
                )
        inc_db, full_db = tmp / "inc" / "radar.duckdb", tmp / "full" / "radar.duckdb"
        inc_db.parent.mkdir()
        full_db.parent.mkdir()
        dbt(["run", "--select", "+fct_fact_versions"], partial, inc_db)
        dbt(["run", "--select", "+fct_fact_versions"], data, inc_db)  # incremental run
        dbt(["run", "--select", "+fct_fact_versions", "--full-refresh"], data, full_db)
        inc, full = table_digest(inc_db), table_digest(full_db)
    result = {
        "quarters_initial": older,
        "quarter_added": newest,
        "incremental": {"rows": inc[0], "digest": inc[1]},
        "full_refresh": {"rows": full[0], "digest": full[1]},
        "identical": inc == full,
    }
    print(json.dumps(result, indent=2))
    return 0 if inc == full else 1


if __name__ == "__main__":
    raise SystemExit(main(*sys.argv[1:]))
