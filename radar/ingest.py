"""Download SEC Financial Statement Data Sets and land them as validated Parquet.

Each quarter is a ZIP of tab-separated files. This step:
  * downloads with a declared User-Agent, retries and backoff (SEC fair-access policy),
  * records a SHA-256 per archive so reruns skip unchanged inputs (idempotent),
  * checks the header contract before reading a single row,
  * parses with RFC 4180 quoting (some fields contain tabs inside quotes),
  * sends rows that break the contract to a quarantine table with a reason,
  * reconciles parsed + quarantined rows against the source line count.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import shutil
import sys
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path

import duckdb

BASE_URL = "https://www.sec.gov/files/dera/data/financial-statement-data-sets/{q}.zip"
USER_AGENT = os.environ.get(
    "SEC_USER_AGENT", "restatement-radar research (vasilen.business@gmail.com)"
)

CONTRACT = {
    "sub": [
        "adsh",
        "cik",
        "name",
        "sic",
        "countryba",
        "stprba",
        "cityba",
        "zipba",
        "bas1",
        "bas2",
        "baph",
        "countryma",
        "stprma",
        "cityma",
        "zipma",
        "mas1",
        "mas2",
        "countryinc",
        "stprinc",
        "ein",
        "former",
        "changed",
        "afs",
        "wksi",
        "fye",
        "form",
        "period",
        "fy",
        "fp",
        "filed",
        "accepted",
        "prevrpt",
        "detail",
        "instance",
        "nciks",
        "aciks",
    ],
    "num": [
        "adsh",
        "tag",
        "version",
        "ddate",
        "qtrs",
        "uom",
        "segments",
        "coreg",
        "value",
        "footnote",
    ],
}

# Row-level rules. A row failing any rule is quarantined with the first failing reason.
RULES = {
    "sub": [
        ("bad_adsh", "NOT regexp_full_match(adsh, '[0-9]{10}-[0-9]{2}-[0-9]{6}')"),
        ("bad_cik", "try_cast(cik AS BIGINT) IS NULL"),
        ("bad_filed", "try_strptime(filed, '%Y%m%d') IS NULL"),
        ("missing_form", "form IS NULL OR form = ''"),
    ],
    "num": [
        ("bad_adsh", "NOT regexp_full_match(adsh, '[0-9]{10}-[0-9]{2}-[0-9]{6}')"),
        ("bad_ddate", "try_strptime(ddate, '%Y%m%d') IS NULL"),
        ("bad_qtrs", "try_cast(qtrs AS INTEGER) IS NULL"),
        ("missing_uom", "uom IS NULL OR uom = ''"),
        (
            "bad_value",
            "value IS NOT NULL AND value <> '' AND try_cast(value AS DOUBLE) IS NULL",
        ),
    ],
}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(quarter: str, dest: Path, attempts: int = 5) -> Path:
    """Download one quarter atomically; retry with exponential backoff."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        return dest
    url = BASE_URL.format(q=quarter)
    for attempt in range(1, attempts + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with (
                urllib.request.urlopen(req, timeout=120) as r,
                tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as tmp,
            ):
                shutil.copyfileobj(r, tmp)
            os.replace(tmp.name, dest)
            return dest
        except (
            OSError,  # includes URLError/HTTPError: network errors, 403 rate limits, 5xx
            http.client.HTTPException,  # includes IncompleteRead: connection cut mid-download
        ) as exc:
            wait = 2**attempt
            print(
                f"  {quarter}: attempt {attempt} failed ({exc}); retrying in {wait}s",
                file=sys.stderr,
            )
            time.sleep(wait)
    raise RuntimeError(f"could not download {url} after {attempts} attempts")


def check_header(path: Path, kind: str) -> None:
    with path.open("r", encoding="utf-8", errors="strict") as f:
        header = f.readline().rstrip("\n").split("\t")
    if header != CONTRACT[kind]:
        raise ValueError(
            f"{path.name}: header contract broken. expected {CONTRACT[kind]}, got {header}"
        )


def count_records(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    """Physical data lines (header excluded). Quoted fields in this source never span lines."""
    return con.sql(
        f"SELECT count(*) FROM read_csv('{path}', columns={{'line':'VARCHAR'}}, "
        "delim=E'\\x01', quote='', escape='', header=true, auto_detect=false)"
    ).fetchone()[0]


def land_file(con, src: Path, kind: str, quarter: str, out: Path) -> dict:
    check_header(src, kind)
    cols = ", ".join(f"'{c}': 'VARCHAR'" for c in CONTRACT[kind])
    con.sql(f"""CREATE OR REPLACE TEMP TABLE landing AS
        SELECT * FROM read_csv('{src}', columns={{{cols}}}, delim='\t', header=true,
             quote='"', escape='"', auto_detect=false, max_line_size=10000000,
             store_rejects=true, rejects_table='parse_rejects', rejects_scan='parse_scans')""")
    parse_rejects = con.sql("SELECT count(*) FROM parse_rejects").fetchone()[0]
    reason = (
        "CASE "
        + " ".join(f"WHEN {cond} THEN '{name}'" for name, cond in RULES[kind])
        + " END"
    )
    con.sql(
        f"CREATE OR REPLACE TEMP TABLE checked AS SELECT *, {reason} AS _reason FROM landing"
    )
    part = out / "parquet" / kind / f"quarter={quarter}"
    qdir = out / "quarantine" / kind / f"quarter={quarter}"
    for d in (part, qdir):
        d.mkdir(parents=True, exist_ok=True)
    con.sql(
        f"COPY (SELECT * EXCLUDE (_reason) FROM checked WHERE _reason IS NULL ORDER BY ALL) "
        f"TO '{part / 'data.parquet'}' (FORMAT parquet, COMPRESSION zstd)"
    )
    con.sql(
        f"COPY (SELECT *, '{quarter}' AS quarter FROM checked WHERE _reason IS NOT NULL ORDER BY ALL) "
        f"TO '{qdir / 'data.parquet'}' (FORMAT parquet)"
    )
    accepted = con.sql("SELECT count(*) FROM checked WHERE _reason IS NULL").fetchone()[
        0
    ]
    quarantined = con.sql(
        "SELECT count(*) FROM checked WHERE _reason IS NOT NULL"
    ).fetchone()[0]
    reasons = dict(
        con.sql(
            "SELECT _reason, count(*) FROM checked WHERE _reason IS NOT NULL GROUP BY 1"
        ).fetchall()
    )
    source_lines = count_records(con, src)
    if accepted + quarantined + parse_rejects != source_lines:
        raise ValueError(
            f"{quarter}/{kind}: reconciliation failed: {accepted} accepted + {quarantined} "
            f"quarantined + {parse_rejects} unparseable != {source_lines} source lines"
        )
    if parse_rejects:
        raise ValueError(
            f"{quarter}/{kind}: {parse_rejects} lines could not be parsed at all"
        )
    return {
        "source_lines": source_lines,
        "accepted": accepted,
        "quarantined": quarantined,
        "quarantine_reasons": reasons,
    }


def land_quarter(quarter: str, archive_or_dir: Path, out: Path, manifest: dict) -> dict:
    digest = sha256(archive_or_dir) if archive_or_dir.is_file() else "fixture-directory"
    previous = manifest.get(quarter)
    done = all(
        (out / "parquet" / k / f"quarter={quarter}" / "data.parquet").exists()
        for k in CONTRACT
    )
    if (
        previous
        and previous.get("sha256") == digest
        and done
        and digest != "fixture-directory"
    ):
        print(f"{quarter}: unchanged input ({digest[:12]}), skipping")
        return previous
    con = duckdb.connect()
    with tempfile.TemporaryDirectory() as tmp:
        if archive_or_dir.is_file():
            with zipfile.ZipFile(archive_or_dir) as z:
                for k in CONTRACT:
                    z.extract(f"{k}.txt", tmp)
            src_dir = Path(tmp)
        else:
            src_dir = archive_or_dir
        entry = {"sha256": digest}
        for kind in CONTRACT:
            entry[kind] = land_file(con, src_dir / f"{kind}.txt", kind, quarter, out)
    print(
        f"{quarter}: num {entry['num']['accepted']:,} accepted, {entry['num']['quarantined']:,} quarantined; "
        f"sub {entry['sub']['accepted']:,} filings"
    )
    return entry


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("quarters", nargs="*", default=[], help="e.g. 2025q1 2025q2")
    p.add_argument(
        "--data", type=Path, default=Path(os.environ.get("RADAR_DATA", "data"))
    )
    p.add_argument(
        "--from-dir",
        type=Path,
        help="land already-extracted <quarter>/{sub,num}.txt folders (fixtures)",
    )
    a = p.parse_args(argv)
    a.data.mkdir(parents=True, exist_ok=True)
    mpath = a.data / "manifest.json"
    manifest = json.loads(mpath.read_text()) if mpath.exists() else {}
    quarters = a.quarters or sorted(d.name for d in a.from_dir.iterdir() if d.is_dir())
    for q in quarters:
        src = a.from_dir / q if a.from_dir else download(q, a.data / "raw" / f"{q}.zip")
        manifest[q] = land_quarter(q, src, a.data, manifest)
        mpath.write_text(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
