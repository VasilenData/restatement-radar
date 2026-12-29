"""Publish the radar as an open data product that anyone can use without an account or a key.

Runs after the dbt build and the gates. It writes static files that GitHub Pages serves:

    docs/api/v1/meta.json                 what was published, when, from which quarters, with file hashes
    docs/api/v1/companies.json            every company in the data: CIK, name, tickers, change count
    docs/api/v1/companies/<cik>.json      every material change for one company, with EDGAR links
    docs/api/v1/latest.json               changes first published by the most recent refresh
    docs/api/v1/changes.parquet           all material changes in one file (query it over HTTPS with DuckDB)
    docs/api/v1/changes.csv.gz            the same rows as CSV
    docs/api/v1/schema/*.json             JSON Schemas for the JSON files
    docs/feeds/latest.xml                 Atom feed: the 200 filings the radar published most recently
    docs/feeds/companies/<cik>.xml        Atom feed per company (latest 20 filings), for alerts in any feed reader

Design rules:
- A change has a stable id (a hash of the fact and the two filings), so it can be referenced across refreshes.
- first_published is kept from the previously published Parquet file: a change is "new" only once.
- Output is deterministic: publishing the same warehouse twice gives byte-identical files.
- check() is the publish contract. The refresh refuses to publish when it fails: totals must equal the mart,
  every JSON file must match its schema, every feed must parse, and a sample of companies is re-derived
  from the warehouse and compared field by field.
"""

from __future__ import annotations

import csv
import datetime as dt
import gzip
import hashlib
import html
import io
import json
import os
import random
import re
import sys
import urllib.request
import zipfile
from collections import defaultdict
from pathlib import Path
from xml.etree import ElementTree as ET

import duckdb

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_VERSION = "1.0"
BASE_URL = os.environ.get(
    "RADAR_BASE_URL", "https://vasilendata.github.io/restatement-radar"
)
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
UA = os.environ.get(
    "SEC_USER_AGENT", "restatement-radar research (vasilen.business@gmail.com)"
)
LATEST_FEED_MAX_FILINGS = 200
LATEST_JSON_MAX_ROWS = 1000
FEED_ENTRY_MAX_ROWS = 12
COMPANY_FEED_MAX_FILINGS = 20
SAMPLE_COMPANIES = 25
ATOM = "http://www.w3.org/2005/Atom"

COLUMNS = [
    "change_id",
    "cik",
    "company",
    "tickers",
    "tag",
    "label",
    "period_end",
    "duration_quarters",
    "before_amount",
    "before_form",
    "before_filed",
    "before_accession",
    "after_amount",
    "after_form",
    "after_filed",
    "after_accession",
    "change_amount",
    "change_pct",
    "change_type",
    "is_amendment",
    "first_published",
]


# ---------------------------------------------------------------- helpers


def change_id(fact_key: str, after_accession: str, before_accession: str) -> str:
    """Stable id for one change: the fact (company, tag, period, duration) and the two filings."""
    raw = f"{fact_key}|{before_accession}|{after_accession}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def filing_url(cik: int, accession: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}/{accession}-index.htm"


def humanize(tag: str) -> str:
    words = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", tag).split()
    return (
        " ".join([words[0]] + [w.lower() if not w.isupper() else w for w in words[1:]])
        if words
        else tag
    )


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def dump(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(obj, separators=(",", ":"), ensure_ascii=False, sort_keys=False)
        + "\n"
    )


def official_labels(data: Path) -> tuple[dict[str, str], str]:
    """Standard-taxonomy labels from the newest cached SEC archive (tag.txt), else none.

    tag.txt lists one row per tag and taxonomy year. Most years agree, but not all: the 2026q3 file labels
    ShareBasedCompensation "Stock issued for compensation - RSUs" in us-gaap/2026 while 2024 and 2025 say
    "Share-Based Payment Arrangement, Noncash Expense". So the label is the one most years agree on, and a tie
    goes to the oldest year.
    """
    zips = sorted((data / "raw").glob("*.zip")) if (data / "raw").exists() else []
    for z in reversed(zips):
        try:
            per_tag: dict[str, list[tuple[str, str]]] = defaultdict(list)
            with zipfile.ZipFile(z) as zf, zf.open("tag.txt") as f:
                rows = csv.DictReader(
                    io.TextIOWrapper(f, encoding="utf-8", errors="replace"),
                    delimiter="\t",
                    quoting=csv.QUOTE_NONE,
                )
                for r in rows:
                    if r.get("custom") == "0" and r.get("tlabel"):
                        per_tag[r["tag"]].append((r.get("version") or "", r["tlabel"]))
            labels = {}
            for tag, pairs in per_tag.items():
                votes: dict[str, list[str]] = defaultdict(list)
                for version, label in pairs:
                    votes[label].append(version)
                labels[tag] = min(
                    votes.items(), key=lambda kv: (-len(kv[1]), min(kv[1]))
                )[0]
            if labels:
                return (
                    labels,
                    f"SEC tag.txt ({z.stem}), majority label across taxonomy years",
                )
        except (KeyError, zipfile.BadZipFile, OSError):
            continue
    return {}, "derived from the tag name"


def load_tickers(data: Path, fetch: bool = True) -> dict[int, list[str]]:
    """CIK -> tickers from the SEC's company_tickers.json. Cached; never a reason to fail a run."""
    cache = data / "company_tickers.json"
    if fetch:
        try:
            req = urllib.request.Request(TICKERS_URL, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=30) as r:
                body = r.read()
            json.loads(body)
            cache.write_bytes(body)
        except Exception as exc:  # noqa: BLE001 - tickers are a convenience, not a gate
            print(
                f"tickers: fetch failed ({exc}); using cache if present",
                file=sys.stderr,
            )
    if not cache.exists():
        return {}
    out: dict[int, list[str]] = defaultdict(list)
    for row in json.loads(cache.read_text()).values():
        out[int(row["cik_str"])].append(str(row["ticker"]).upper())
    return {k: sorted(set(v)) for k, v in out.items()}


def previous_first_published(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    con = duckdb.connect()
    rows = con.execute(
        "select change_id, strftime(first_published, '%Y-%m-%d') from read_parquet(?)",
        [str(path)],
    ).fetchall()
    con.close()
    return dict(rows)


# ---------------------------------------------------------------- build


def fetch_changes(
    con,
    labels: dict[str, str],
    tickers: dict[int, list[str]],
    known: dict[str, str],
    today: str,
):
    head = dict(con.execute("select tag, label from headline_concepts").fetchall())
    rows = con.execute(
        """select c.fact_key, c.cik, d.company_name, c.tag,
                  strftime(c.period_end, '%Y-%m-%d'), c.duration_quarters,
                  c.previous_amount, c.previous_form, strftime(c.previous_filed_date, '%Y-%m-%d'), c.previous_adsh,
                  c.amount, c.form, strftime(c.filed_date, '%Y-%m-%d'), c.adsh,
                  c.change_amount, c.change_pct, c.change_type, c.is_amendment
           from fct_reported_changes c join dim_companies d using (cik)
           where c.is_material"""
    ).fetchall()
    out = []
    for r in rows:
        (
            fk,
            cik,
            name,
            tag,
            pe,
            dq,
            ba,
            bf,
            bd,
            bacc,
            aa,
            af,
            ad,
            aacc,
            ca,
            cp,
            ct,
            am,
        ) = r
        cid = change_id(fk, aacc, bacc)
        out.append(
            {
                "change_id": cid,
                "cik": int(cik),
                "company": name,
                "tickers": " ".join(tickers.get(int(cik), [])),
                "tag": tag,
                "label": head.get(tag) or labels.get(tag) or humanize(tag),
                "period_end": pe,
                "duration_quarters": int(dq),
                "before_amount": float(ba),
                "before_form": bf,
                "before_filed": bd,
                "before_accession": bacc,
                "after_amount": float(aa),
                "after_form": af,
                "after_filed": ad,
                "after_accession": aacc,
                "change_amount": float(ca),
                "change_pct": None if cp is None else round(float(cp), 6),
                "change_type": ct,
                "is_amendment": bool(am),
                "first_published": known.get(cid, today),
            }
        )
    out.sort(
        key=lambda x: (
            x["cik"],
            x["tag"],
            x["period_end"],
            x["duration_quarters"],
            x["after_filed"],
            x["change_id"],
        )
    )
    ids = [x["change_id"] for x in out]
    if len(ids) != len(set(ids)):
        raise RuntimeError("change_id collision: two changes hash to the same id")
    return out


def change_obj(x: dict) -> dict:
    return {
        "id": x["change_id"],
        "concept": {"tag": x["tag"], "label": x["label"]},
        "period_end": x["period_end"],
        "duration_quarters": x["duration_quarters"],
        "before": {
            "amount": x["before_amount"],
            "form": x["before_form"],
            "filed": x["before_filed"],
            "accession": x["before_accession"],
            "url": filing_url(x["cik"], x["before_accession"]),
        },
        "after": {
            "amount": x["after_amount"],
            "form": x["after_form"],
            "filed": x["after_filed"],
            "accession": x["after_accession"],
            "url": filing_url(x["cik"], x["after_accession"]),
        },
        "change": {
            "amount": x["change_amount"],
            "pct": x["change_pct"],
            "type": x["change_type"],
        },
        "first_published": x["first_published"],
    }


def notices(con) -> dict[int, dict]:
    rows = con.execute(
        """select cik, strftime(notice_date, '%Y-%m-%d'), notice_adsh, status
           from mart_restatement_recall"""
    ).fetchall()
    return {
        int(c): {
            "date": d,
            "accession": a,
            "url": filing_url(int(c), a),
            "radar_status": s,
        }
        for c, d, a, s in rows
    }


def write_bulk(changes: list[dict], api: Path) -> None:
    """Parquet via DuckDB (single thread, fixed order, so the bytes are reproducible) and gzip CSV with mtime 0."""
    api.mkdir(parents=True, exist_ok=True)
    tmp = api / "_changes.csv"
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(COLUMNS)
        for x in changes:
            w.writerow(
                [
                    ""
                    if x[c] is None
                    else (
                        "true" if x[c] is True else "false" if x[c] is False else x[c]
                    )
                    for c in COLUMNS
                ]
            )
    raw = tmp.read_bytes()
    with gzip.GzipFile(api / "changes.csv.gz", "wb", mtime=0, compresslevel=9) as g:
        g.write(raw)
    con = duckdb.connect()
    con.execute("set threads=1")
    con.execute("set preserve_insertion_order=true")
    cols = {
        "change_id": "VARCHAR",
        "cik": "BIGINT",
        "company": "VARCHAR",
        "tickers": "VARCHAR",
        "tag": "VARCHAR",
        "label": "VARCHAR",
        "period_end": "DATE",
        "duration_quarters": "INTEGER",
        "before_amount": "DOUBLE",
        "before_form": "VARCHAR",
        "before_filed": "DATE",
        "before_accession": "VARCHAR",
        "after_amount": "DOUBLE",
        "after_form": "VARCHAR",
        "after_filed": "DATE",
        "after_accession": "VARCHAR",
        "change_amount": "DOUBLE",
        "change_pct": "DOUBLE",
        "change_type": "VARCHAR",
        "is_amendment": "BOOLEAN",
        "first_published": "DATE",
    }
    con.execute(
        f"""copy (select * from read_csv(?, header=true, columns={json.dumps(cols)}, nullstr=''))
            to '{api / "changes.parquet"}' (format parquet, compression zstd, row_group_size 20000)""",
        [str(tmp)],
    )
    con.close()
    tmp.unlink()


def atom_feed(
    path: Path,
    feed_id: str,
    title: str,
    self_url: str,
    alt_url: str,
    updated: str,
    entries: list[dict],
) -> None:
    ET.register_namespace("", ATOM)
    f = ET.Element(f"{{{ATOM}}}feed")
    ET.SubElement(f, f"{{{ATOM}}}id").text = feed_id
    ET.SubElement(f, f"{{{ATOM}}}title").text = title
    ET.SubElement(f, f"{{{ATOM}}}updated").text = f"{updated}T00:00:00Z"
    ET.SubElement(
        f, f"{{{ATOM}}}link", rel="self", type="application/atom+xml", href=self_url
    )
    ET.SubElement(f, f"{{{ATOM}}}link", rel="alternate", type="text/html", href=alt_url)
    a = ET.SubElement(f, f"{{{ATOM}}}author")
    ET.SubElement(a, f"{{{ATOM}}}name").text = "Restatement Radar"
    ET.SubElement(
        f,
        f"{{{ATOM}}}generator",
        uri="https://github.com/VasilenData/restatement-radar",
    ).text = "radar.publish"
    for e in entries:
        el = ET.SubElement(f, f"{{{ATOM}}}entry")
        ET.SubElement(el, f"{{{ATOM}}}id").text = e["id"]
        ET.SubElement(el, f"{{{ATOM}}}title").text = e["title"]
        ET.SubElement(
            el, f"{{{ATOM}}}link", rel="alternate", type="text/html", href=e["link"]
        )
        ET.SubElement(el, f"{{{ATOM}}}published").text = f"{e['published']}T00:00:00Z"
        ET.SubElement(el, f"{{{ATOM}}}updated").text = f"{e['updated']}T00:00:00Z"
        ET.SubElement(el, f"{{{ATOM}}}summary").text = e["summary"]
        ET.SubElement(el, f"{{{ATOM}}}content", type="html").text = e["content"]
    ET.indent(f)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(
        b'<?xml version="1.0" encoding="utf-8"?>\n'
        + ET.tostring(f, encoding="utf-8")
        + b"\n"
    )


def money(v: float) -> str:
    a = abs(v)
    s = (
        f"{a / 1e9:,.2f}B"
        if a >= 1e9
        else f"{a / 1e6:,.2f}M"
        if a >= 1e6
        else f"{a:,.0f}"
    )
    return ("-" if v < 0 else "") + "$" + s


def filing_entries(rows: list[dict]) -> list[dict]:
    """One feed entry per (company, filing that changed earlier figures), newest first."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for x in rows:
        groups[(x["cik"], x["after_accession"])].append(x)
    entries = []
    for (cik, acc), xs in groups.items():
        xs.sort(
            key=lambda x: (
                -(abs(x["change_pct"]) if x["change_pct"] is not None else 1e9),
                x["tag"],
                x["period_end"],
            )
        )
        f0 = xs[0]
        n = len(xs)
        lines = "".join(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                html.escape(x["label"]),
                x["period_end"],
                money(x["before_amount"]),
                money(x["after_amount"]),
                "from 0"
                if x["change_pct"] is None
                else f"{x['change_pct'] * 100:+.1f}%",
            )
            for x in xs[:FEED_ENTRY_MAX_ROWS]
        )
        more = (
            f"<p>{n - FEED_ENTRY_MAX_ROWS} more in the API.</p>"
            if n > FEED_ENTRY_MAX_ROWS
            else ""
        )
        content = (
            f"<p>{html.escape(f0['company'])} filed a {html.escape(f0['after_form'])} on {f0['after_filed']} that changed "
            f"{n} figure{'s' if n != 1 else ''} it had reported earlier by 0.5% or more.</p>"
            "<table><tr><th>Figure</th><th>Period end</th><th>As first reported</th><th>Now</th><th>Change</th></tr>"
            f"{lines}</table>{more}"
            f'<p><a href="{BASE_URL}/api/v1/companies/{cik}.json">All changes (JSON)</a></p>'
        )
        types = sorted({x["change_type"] for x in xs})
        entries.append(
            {
                "id": f"tag:vasilendata.github.io,2026:restatement-radar:{cik}:{acc}",
                "title": f"{f0['company']}: {n} reported figure{'s' if n != 1 else ''} changed in a {f0['after_form']} filed {f0['after_filed']}",
                "link": filing_url(cik, acc),
                "published": f0["after_filed"],
                "updated": max(x["first_published"] for x in xs),
                "summary": f"{n} change{'s' if n != 1 else ''} ({', '.join(types)}). Largest: {f0['label']} for {f0['period_end']}, "
                f"{money(f0['before_amount'])} to {money(f0['after_amount'])}.",
                "content": content,
                "_filed": f0["after_filed"],
            }
        )
    entries.sort(key=lambda e: (e["_filed"], e["id"]), reverse=True)
    return entries


def build(
    db: str,
    out: str = "docs",
    data: str = "data",
    today: str | None = None,
    fetch_tickers: bool = True,
) -> dict:
    today = today or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")  # noqa: UP017
    out_p, data_p = Path(out), Path(data)
    api, feeds = out_p / "api" / "v1", out_p / "feeds"
    known = previous_first_published(api / "changes.parquet")
    labels, label_source = official_labels(data_p)
    tickers = load_tickers(data_p, fetch=fetch_tickers)
    con = duckdb.connect(db, read_only=True)
    changes = fetch_changes(con, labels, tickers, known, today)
    companies = con.execute(
        "select cik, company_name, strftime(last_filed_date, '%Y-%m-%d') from dim_companies order by cik"
    ).fetchall()
    window_end = con.execute(
        "select strftime(max(filed_date), '%Y-%m-%d') from stg_sec__submissions"
    ).fetchone()[0]
    note = notices(con)
    con.close()

    by_cik: dict[int, list[dict]] = defaultdict(list)
    for x in changes:
        by_cik[x["cik"]].append(x)

    # clear previous per-company files so a company that drops out does not leave a stale file behind
    for d in (api / "companies", feeds / "companies"):
        if d.exists():
            for p in d.iterdir():
                p.unlink()
    write_bulk(changes, api)

    index_rows = []
    for cik, name, last_filed in companies:
        cik = int(cik)
        xs = sorted(
            by_cik.get(cik, []),
            key=lambda x: (x["after_filed"], x["tag"], x["period_end"], x["change_id"]),
            reverse=True,
        )
        by_type: dict[str, int] = defaultdict(int)
        for x in xs:
            by_type[x["change_type"]] += 1
        n = note.get(cik)
        t = tickers.get(cik, [])
        doc = {
            "schema_version": SCHEMA_VERSION,
            "cik": cik,
            "name": name,
            "tickers": t,
            "last_filed": last_filed,
            "sec_url": f"https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK={cik}&type=10-&dateb=&owner=include&count=40",
            "feed_url": f"{BASE_URL}/feeds/companies/{cik}.xml",
            "material_changes": len(xs),
            "changes_by_type": dict(sorted(by_type.items())),
            "restatement_notice": n,
            "changes": [change_obj(x) for x in xs],
        }
        dump(api / "companies" / f"{cik}.json", doc)
        index_rows.append(
            [
                cik,
                name,
                t,
                len(xs),
                xs[0]["after_filed"] if xs else None,
                n["radar_status"] if n else None,
            ]
        )
        entries = filing_entries(xs)[:COMPANY_FEED_MAX_FILINGS]
        atom_feed(
            feeds / "companies" / f"{cik}.xml",
            f"tag:vasilendata.github.io,2026:restatement-radar:{cik}",
            f"Restatement Radar: {name}",
            f"{BASE_URL}/feeds/companies/{cik}.xml",
            f"{BASE_URL}/api/v1/companies/{cik}.json",
            max([e["updated"] for e in entries], default=window_end),
            entries,
        )

    dump(
        api / "companies.json",
        {
            "schema_version": SCHEMA_VERSION,
            "fields": [
                "cik",
                "name",
                "tickers",
                "material_changes",
                "last_change_filed",
                "notice_status",
            ],
            "rows": index_rows,
        },
    )

    new = [x for x in changes if x["first_published"] == today]
    new_sorted = sorted(
        new, key=lambda x: (x["after_filed"], x["cik"], x["change_id"]), reverse=True
    )
    dump(
        api / "latest.json",
        {
            "schema_version": SCHEMA_VERSION,
            "published": today,
            "new_changes": len(new),
            "truncated": len(new) > LATEST_JSON_MAX_ROWS,
            "changes": [
                dict(change_obj(x), cik=x["cik"], company=x["company"])
                for x in new_sorted[:LATEST_JSON_MAX_ROWS]
            ],
        },
    )
    # The feed rolls: filings ordered by when the radar first published them, then by filing date, so a week
    # with no new filings keeps the previous items instead of serving an empty feed.
    latest_entries = sorted(
        filing_entries(changes),
        key=lambda e: (e["updated"], e["_filed"], e["id"]),
        reverse=True,
    )[:LATEST_FEED_MAX_FILINGS]
    atom_feed(
        feeds / "latest.xml",
        "tag:vasilendata.github.io,2026:restatement-radar:latest",
        "Restatement Radar: newly detected changes to reported figures",
        f"{BASE_URL}/feeds/latest.xml",
        f"{BASE_URL}/",
        max([e["updated"] for e in latest_entries], default=today),
        latest_entries,
    )

    schema_dir = api / "schema"
    schema_dir.mkdir(parents=True, exist_ok=True)
    for name, s in SCHEMAS.items():
        (schema_dir / f"{name}.schema.json").write_text(json.dumps(s, indent=2) + "\n")

    files = {}
    for rel in ["changes.parquet", "changes.csv.gz", "companies.json", "latest.json"]:
        p = api / rel
        files[rel] = {"bytes": p.stat().st_size, "sha256": sha256_file(p)}
    gone = sorted(set(known) - {x["change_id"] for x in changes})
    meta = {
        "schema_version": SCHEMA_VERSION,
        "published": today,
        "base_url": BASE_URL,
        "data_window_end": window_end,
        "companies": len(companies),
        "companies_with_changes": len(by_cik),
        "material_changes": len(changes),
        "new_since_previous": len(new) if known else None,
        "withdrawn_since_previous": len(gone) if known else None,
        "first_publication": not known,
        "label_source": label_source,
        "tickers_known_for": sum(1 for c, _, _ in companies if tickers.get(int(c))),
        "files": files,
        "licence": "Derived from SEC EDGAR public data. Code MIT.",
    }
    dump(api / "meta.json", meta)
    return meta


# ---------------------------------------------------------------- schemas and contract

_filing = {
    "type": "object",
    "required": ["amount", "form", "filed", "accession", "url"],
    "additionalProperties": False,
    "properties": {
        "amount": {"type": "number"},
        "form": {"type": "string"},
        "filed": {"type": "string", "format": "date"},
        "accession": {"type": "string", "pattern": r"^\d{10}-\d{2}-\d{6}$"},
        "url": {"type": "string"},
    },
}
_change = {
    "type": "object",
    "required": [
        "id",
        "concept",
        "period_end",
        "duration_quarters",
        "before",
        "after",
        "change",
        "first_published",
    ],
    "properties": {
        "id": {"type": "string", "pattern": "^[0-9a-f]{16}$"},
        "concept": {
            "type": "object",
            "required": ["tag", "label"],
            "properties": {"tag": {"type": "string"}, "label": {"type": "string"}},
        },
        "period_end": {"type": "string", "format": "date"},
        "duration_quarters": {"type": "integer", "minimum": 0},
        "before": _filing,
        "after": _filing,
        "change": {
            "type": "object",
            "required": ["amount", "pct", "type"],
            "properties": {
                "amount": {"type": "number"},
                "pct": {"type": ["number", "null"]},
                "type": {
                    "enum": [
                        "recast_in_later_report",
                        "amendment",
                        "scale_error",
                        "sign_flip",
                    ]
                },
            },
        },
        "first_published": {"type": "string", "format": "date"},
        "cik": {"type": "integer"},
        "company": {"type": "string"},
    },
}
SCHEMAS = {
    "company": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"{BASE_URL}/api/v1/schema/company.schema.json",
        "title": "Restatement Radar: one company",
        "type": "object",
        "required": [
            "schema_version",
            "cik",
            "name",
            "tickers",
            "material_changes",
            "changes_by_type",
            "restatement_notice",
            "changes",
            "feed_url",
        ],
        "properties": {
            "schema_version": {"const": SCHEMA_VERSION},
            "cik": {"type": "integer", "minimum": 1},
            "name": {"type": "string"},
            "tickers": {"type": "array", "items": {"type": "string"}},
            "last_filed": {"type": ["string", "null"]},
            "sec_url": {"type": "string"},
            "feed_url": {"type": "string"},
            "material_changes": {"type": "integer", "minimum": 0},
            "changes_by_type": {
                "type": "object",
                "additionalProperties": {"type": "integer"},
            },
            "restatement_notice": {
                "type": ["object", "null"],
                "required": ["date", "accession", "url", "radar_status"],
                "properties": {"radar_status": {"type": "string"}},
            },
            "changes": {"type": "array", "items": _change},
        },
    },
    "companies": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"{BASE_URL}/api/v1/schema/companies.schema.json",
        "title": "Restatement Radar: company index",
        "type": "object",
        "required": ["schema_version", "fields", "rows"],
        "properties": {
            "schema_version": {"const": SCHEMA_VERSION},
            "fields": {
                "const": [
                    "cik",
                    "name",
                    "tickers",
                    "material_changes",
                    "last_change_filed",
                    "notice_status",
                ]
            },
            "rows": {
                "type": "array",
                "items": {
                    "type": "array",
                    "prefixItems": [
                        {"type": "integer"},
                        {"type": "string"},
                        {"type": "array", "items": {"type": "string"}},
                        {"type": "integer", "minimum": 0},
                        {"type": ["string", "null"]},
                        {"type": ["string", "null"]},
                    ],
                    "minItems": 6,
                    "maxItems": 6,
                },
            },
        },
    },
    "latest": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"{BASE_URL}/api/v1/schema/latest.schema.json",
        "title": "Restatement Radar: changes first published by the latest refresh",
        "type": "object",
        "required": [
            "schema_version",
            "published",
            "new_changes",
            "truncated",
            "changes",
        ],
        "properties": {
            "schema_version": {"const": SCHEMA_VERSION},
            "published": {"type": "string", "format": "date"},
            "new_changes": {"type": "integer", "minimum": 0},
            "truncated": {"type": "boolean"},
            "changes": {
                "type": "array",
                "items": {
                    **_change,
                    "required": _change["required"] + ["cik", "company"],
                },
            },
        },
    },
    "meta": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"{BASE_URL}/api/v1/schema/meta.schema.json",
        "title": "Restatement Radar: publication metadata",
        "type": "object",
        "required": [
            "schema_version",
            "published",
            "material_changes",
            "companies",
            "files",
        ],
        "properties": {
            "schema_version": {"const": SCHEMA_VERSION},
            "published": {"type": "string", "format": "date"},
            "material_changes": {"type": "integer", "minimum": 0},
            "companies": {"type": "integer", "minimum": 0},
            "files": {
                "type": "object",
                "additionalProperties": {
                    "type": "object",
                    "required": ["bytes", "sha256"],
                    "properties": {
                        "bytes": {"type": "integer"},
                        "sha256": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
                    },
                },
            },
        },
    },
}


def check(db: str, out: str = "docs", seed: str = "radar") -> dict:
    """The publish contract. Returns {"pass": bool, ...}; the refresh turns it into a gate."""
    from jsonschema import Draft202012Validator, FormatChecker

    api, feeds = Path(out) / "api" / "v1", Path(out) / "feeds"
    v = {
        k: Draft202012Validator(s, format_checker=FormatChecker())
        for k, s in SCHEMAS.items()
    }
    problems: list[str] = []

    def validate(kind: str, doc, where: str):
        errs = sorted(v[kind].iter_errors(doc), key=lambda e: list(e.path))
        if errs:
            problems.append(f"{where}: {errs[0].message[:200]}")

    con = duckdb.connect(db, read_only=True)
    mart_rows = con.execute(
        "select count(*) from fct_reported_changes where is_material"
    ).fetchone()[0]
    mart_companies = con.execute("select count(*) from dim_companies").fetchone()[0]
    filings_per_cik = dict(
        con.execute(
            "select cik, count(distinct adsh) from fct_reported_changes where is_material group by 1"
        ).fetchall()
    )

    meta = json.loads((api / "meta.json").read_text())
    validate("meta", meta, "meta.json")
    for rel, f in meta["files"].items():
        if sha256_file(api / rel) != f["sha256"]:
            problems.append(f"{rel}: sha256 differs from meta.json")

    pq = duckdb.connect()
    pq_rows, pq_ids = pq.execute(
        "select count(*), count(distinct change_id) from read_parquet(?)",
        [str(api / "changes.parquet")],
    ).fetchone()
    with gzip.open(api / "changes.csv.gz", "rt", encoding="utf-8") as g:
        csv_rows = sum(1 for _ in csv.reader(g)) - 1

    index = json.loads((api / "companies.json").read_text())
    validate("companies", index, "companies.json")
    latest = json.loads((api / "latest.json").read_text())
    validate("latest", latest, "latest.json")

    files = sorted((api / "companies").glob("*.json"))
    total = 0
    by_cik_count = {}
    for p in files:
        doc = json.loads(p.read_text())
        validate("company", doc, p.name)
        if doc["material_changes"] != len(doc["changes"]):
            problems.append(f"{p.name}: material_changes != len(changes)")
        total += len(doc["changes"])
        by_cik_count[doc["cik"]] = len(doc["changes"])
    index_total = sum(r[3] for r in index["rows"])

    feed_files = sorted((feeds / "companies").glob("*.xml"))
    feed_mismatch = 0
    for p in feed_files:
        try:
            root = ET.parse(p).getroot()
        except ET.ParseError as exc:
            problems.append(f"feed {p.name}: {exc}")
            continue
        if root.tag != f"{{{ATOM}}}feed":
            problems.append(f"feed {p.name}: not an Atom feed")
        n = len(root.findall(f"{{{ATOM}}}entry"))
        if n != min(filings_per_cik.get(int(p.stem), 0), COMPANY_FEED_MAX_FILINGS):
            feed_mismatch += 1
    try:
        latest_feed_entries = len(
            ET.parse(feeds / "latest.xml").getroot().findall(f"{{{ATOM}}}entry")
        )
    except (ET.ParseError, FileNotFoundError) as exc:
        problems.append(f"latest.xml: {exc}")
        latest_feed_entries = -1

    # Re-derive a sample of companies straight from the warehouse and compare amounts and filings.
    rng = random.Random(f"{seed}:{meta['published']}")
    with_changes = sorted(c for c, n in by_cik_count.items() if n)
    sample = rng.sample(with_changes, min(SAMPLE_COMPANIES, len(with_changes)))
    sample_mismatch = []
    for cik in sample:
        want = sorted(
            con.execute(
                """select adsh, previous_adsh, tag, strftime(period_end, '%Y-%m-%d'), duration_quarters, amount, previous_amount
                   from fct_reported_changes where is_material and cik = ?""",
                [cik],
            ).fetchall()
        )
        doc = json.loads((api / "companies" / f"{cik}.json").read_text())
        got = sorted(
            (
                c["after"]["accession"],
                c["before"]["accession"],
                c["concept"]["tag"],
                c["period_end"],
                c["duration_quarters"],
                c["after"]["amount"],
                c["before"]["amount"],
            )
            for c in doc["changes"]
        )
        if [tuple(r) for r in want] != got:
            sample_mismatch.append(cik)
    con.close()

    counts = {
        "mart_material_changes": mart_rows,
        "parquet_rows": pq_rows,
        "parquet_distinct_ids": pq_ids,
        "csv_rows": csv_rows,
        "company_files": len(files),
        "mart_companies": mart_companies,
        "company_file_changes": total,
        "index_changes": index_total,
        "feed_files": len(feed_files),
        "feeds_with_wrong_entry_count": feed_mismatch,
        "latest_feed_entries": latest_feed_entries,
        "sampled_companies": len(sample),
        "sample_mismatches": len(sample_mismatch),
    }
    equal = (
        mart_rows
        == pq_rows
        == pq_ids
        == csv_rows
        == total
        == index_total
        == meta["material_changes"]
    )
    if not equal:
        problems.append(f"row totals differ: {counts}")
    if (
        len(files) != mart_companies
        or len(feed_files) != mart_companies
        or len(index["rows"]) != mart_companies
    ):
        problems.append("company file, feed or index count differs from dim_companies")
    if feed_mismatch:
        problems.append(f"{feed_mismatch} feeds have the wrong number of entries")
    if sample_mismatch:
        problems.append(f"re-derived companies differ: {sample_mismatch[:5]}")
    return {"pass": not problems, "counts": counts, "problems": problems[:20]}


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    cmd = argv[0] if argv else "build"
    db = (
        argv[1]
        if len(argv) > 1
        else os.environ.get("RADAR_DB", str(ROOT / "dbt" / "target" / "radar.duckdb"))
    )
    out = argv[2] if len(argv) > 2 else str(ROOT / "docs")
    data = os.environ.get("RADAR_DATA", str(ROOT / "data"))
    if cmd == "build":
        meta = build(db, out, data)
        print(
            json.dumps(
                {
                    k: meta[k]
                    for k in (
                        "published",
                        "material_changes",
                        "companies",
                        "new_since_previous",
                        "label_source",
                    )
                }
            )
        )
        return 0
    if cmd == "check":
        r = check(db, out)
        print(json.dumps(r))
        return 0 if r["pass"] else 1
    print("usage: python -m radar.publish [build|check] [db] [out]", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
