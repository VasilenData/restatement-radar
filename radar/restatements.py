"""Check the radar against the SEC's own record of restatements: 8-K Item 4.02 non-reliance notices.

A company files Item 4.02 when its earlier financial statements "should no longer be relied upon".
That list is independent of the radar, so it measures recall: of the companies that formally said
their numbers were wrong, how many did the radar flag, and why did it miss the rest?

    python -m radar.restatements fetch            # notice list from SEC full-text search
    (dbt build)                                   # mart_restatement_recall classifies every company
    python -m radar.restatements measure DB       # base rates, precision, a reason for every miss
    python -m radar.restatements verify           # recompute the published summary from its own rows

The notice list comes from EDGAR full-text search with three phrasings, keeping only filings whose
structured Items field (set by the filer) contains 4.02. If SEC search is down, the last published
list is reused and the run says so.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import os
import shutil
import statistics
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "data"
PUBLISHED_LIST = OUT / "item_402_notices.csv"
RESULT = OUT / "restatement_recall.json"
UA = "restatement-radar research (vasilen.business@gmail.com)"
SEARCH = "https://efts.sec.gov/LATEST/search-index"
QUERIES = (
    '"Item 4.02"',
    '"Non-Reliance on Previously Issued Financial Statements"',
    '"should no longer be relied upon"',
)
FIRST_NOTICE = "2024-10-01"
COLUMNS = ("notice_adsh", "cik", "notice_date", "notice_form")
CAUGHT = ("caught_via_amendment", "caught_via_later_report")
MISSED = ("changed_below_threshold", "rereported_unchanged", "nothing_rereported")
NOT_DETECTABLE = ("not_in_data", "no_later_report")
STATUSES = CAUGHT + MISSED + NOT_DETECTABLE
REASONS = (
    "original_before_window",
    "non_usd_values",
    "no_changed_value_found",
    "api_error",
)
THRESHOLD = 0.005


def _get(url: str, tries: int = 5) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except Exception:
            if attempt == tries - 1:
                raise
            time.sleep(2 * (attempt + 1))
    raise AssertionError("unreachable")


def notices_from_hits(hits: list[dict]) -> dict[tuple[str, int], dict]:
    """One row per (filing, company) whose structured Items field contains 4.02."""
    rows = {}
    for h in hits:
        s = h["_source"]
        if "4.02" not in (s.get("items") or []):
            continue
        for cik in s["ciks"]:
            rows[(s["adsh"], int(cik))] = {
                "notice_adsh": s["adsh"],
                "cik": int(cik),
                "notice_date": s["file_date"],
                "notice_form": s["form"],
            }
    return rows


def search(query: str, start: str, end: str, get=_get) -> tuple[int, list[dict]]:
    hits, offset, total = [], 0, None
    while total is None or (offset < total and offset < 10000):
        qs = urllib.parse.urlencode(
            {
                "q": query,
                "forms": "8-K",
                "dateRange": "custom",
                "startdt": start,
                "enddt": end,
                "from": offset,
            }
        )
        page = get(f"{SEARCH}?{qs}")
        total = page["hits"]["total"]["value"]
        batch = page["hits"]["hits"]
        if not batch:
            break
        hits += batch
        offset += len(batch)
        time.sleep(0.2)  # well under SEC's 10 requests a second
    return total, hits


def write_list(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(
            sorted(rows, key=lambda r: (r["notice_date"], r["notice_adsh"], r["cik"]))
        )
    tmp.replace(path)


def fetch(
    data: Path, today: dt.date | None = None, get=_get, published: Path = PUBLISHED_LIST
) -> dict:
    """Write the notice list to data/item_402_notices.csv and the published copy; fall back if SEC is down."""
    end = (today or dt.date.today()).isoformat()
    target = Path(data) / "item_402_notices.csv"
    try:
        rows, per_query = {}, {}
        for q in QUERIES:
            total, hits = search(q, FIRST_NOTICE, end, get)
            found = notices_from_hits(hits)
            per_query[q] = {
                "hits": total,
                "item_402_filings": len({k[0] for k in found}),
            }
            rows.update(found)
        write_list(list(rows.values()), target)
        write_list(list(rows.values()), published)
        info = {
            "source": "sec_full_text_search",
            "searched": [FIRST_NOTICE, end],
            "queries": per_query,
        }
    except (
        Exception
    ) as exc:  # keep the weekly run alive on the last good list, and say so
        if not published.exists():
            raise
        shutil.copyfile(published, target)
        info = {
            "source": "last_published_list",
            "error": f"{type(exc).__name__}: {exc}"[:300],
        }
    with target.open() as f:
        n = list(csv.DictReader(f))
    info |= {
        "filings": len({r["notice_adsh"] for r in n}),
        "companies": len({r["cik"] for r in n}),
    }
    print(json.dumps(info))
    return info


def miss_reason(
    facts: dict, later_adsh: set[str], notice_date: str, window_start: str
) -> tuple[str, dict | None]:
    """Use SEC company facts to explain a miss.

    A USD value the radar could not compare was first filed before the loaded window. A value in another
    currency is never compared, so any earlier one a later report changed explains the miss, inside the
    window or not.
    """
    later = {a.replace("-", "") for a in later_adsh}
    usd, other = None, None
    for taxonomy, tags in facts.get("facts", {}).items():
        for tag, t in sorted(tags.items()):
            for unit, values in sorted(t.get("units", {}).items()):
                by_period: dict[tuple, list] = {}
                for v in values:
                    if v["end"] < notice_date:
                        by_period.setdefault((v.get("start"), v["end"]), []).append(v)
                for (start, end), vs in sorted(
                    by_period.items(), key=lambda kv: (str(kv[0][0]), kv[0][1])
                ):
                    cutoff = (
                        window_start if unit in ("USD", "USD/shares") else notice_date
                    )
                    old = [v for v in vs if v["filed"] < cutoff]
                    new = [v for v in vs if v["accn"].replace("-", "") in later]
                    for n in new:
                        for o in old:
                            moved = o["val"] != n["val"] and (
                                o["val"] == 0
                                or abs(n["val"] - o["val"]) / abs(o["val"]) >= THRESHOLD
                            )
                            if not moved:
                                continue
                            example = {
                                "tag": f"{taxonomy}:{tag}",
                                "unit": unit,
                                "period_start": start,
                                "period_end": end,
                                "original": [o["val"], o["form"], o["filed"]],
                                "restated": [n["val"], n["form"], n["filed"]],
                            }
                            if unit in ("USD", "USD/shares"):
                                usd = usd or example
                            else:
                                other = other or example
    if usd:
        return "original_before_window", usd
    if other:
        return "non_usd_values", other
    return "no_changed_value_found", None


def _pct(a: int, b: int) -> float | None:
    return round(100 * a / b, 1) if b else None


def summarize(companies: list[dict]) -> dict:
    """Pure: the headline numbers, recomputable from the published rows alone (see verify)."""
    by = {s: sum(c["status"] == s for c in companies) for s in STATUSES}
    detectable = sum(by[s] for s in CAUGHT + MISSED)
    caught = sum(by[s] for s in CAUGHT)
    lags = sorted(
        c["days_to_flag"]
        for c in companies
        if c["status"] in CAUGHT and c["days_to_flag"] is not None
    )
    reasons = {
        r: sum(c.get("miss_reason") == r for c in companies if c["status"] in MISSED)
        for r in REASONS
    }
    return {
        "companies_with_notice": len(companies),
        "by_status": by,
        "detectable": detectable,
        "caught": caught,
        "caught_via_amendment": by["caught_via_amendment"],
        "recall_pct": _pct(caught, detectable),
        "amendment_recall_pct": _pct(by["caught_via_amendment"], detectable),
        "median_days_notice_to_flag": statistics.median(lags) if lags else None,
        "missed": detectable - caught,
        "miss_reasons": reasons,
    }


BASE_RATE_SQL = """
with notices as (select distinct cik from stg_sec__item_402_notices),
dates as (select distinct notice_date as d from mart_restatement_recall),
others as (select distinct cik from stg_sec__submissions where cik not in (select cik from notices)),
eligible as (
    select d, o.cik from dates, others o
    where exists (select 1 from stg_sec__submissions s where s.cik = o.cik and s.filed_date >= d)
),
flagged as (
    select e.d, e.cik,
        exists (select 1 from fct_reported_changes r where r.cik = e.cik and r.is_material
                and r.filed_date >= e.d and r.period_end < e.d) as any_change,
        exists (select 1 from fct_reported_changes r where r.cik = e.cik and r.is_material and r.is_amendment
                and r.filed_date >= e.d and r.period_end < e.d) as amendment_change
    from eligible e
)
select count(distinct d), count(*), avg(any_change::int), avg(amendment_change::int) from flagged
"""

PRECISION_SQL = """
select count(distinct cik),
       count(distinct cik) filter (where cik in (select cik from stg_sec__item_402_notices))
from fct_reported_changes where is_material and is_amendment and filed_date between ? and ?
"""


def lookback_days() -> int:
    """The recall_lookback_days var the dbt project builds mart_restatement_recall with."""
    import yaml

    project = yaml.safe_load((ROOT / "dbt" / "dbt_project.yml").read_text())
    return int(project["vars"]["recall_lookback_days"])


def measure(
    db: str, out: Path = RESULT, facts=None, lookback: int | None = None
) -> dict:
    import duckdb

    con = duckdb.connect(db, read_only=True)
    cols = [
        d[0]
        for d in con.execute(
            "select * from mart_restatement_recall limit 0"
        ).description
    ]
    rows = [
        dict(zip(cols, r, strict=True))
        for r in con.execute(
            "select * from mart_restatement_recall order by notice_date, cik"
        ).fetchall()
    ]
    window = con.execute(
        "select min(filed_date), max(filed_date) from stg_sec__submissions"
    ).fetchone()
    window_start = window[0].isoformat()
    lookback = lookback_days() if lookback is None else lookback
    cohort = (window[0] + dt.timedelta(days=lookback), window[1])
    if rows and min(r["notice_date"] for r in rows) < cohort[0]:
        raise ValueError(
            f"mart_restatement_recall has notices before {cohort[0]}: it was built with a "
            f"recall_lookback_days other than {lookback}"
        )
    facts = facts or (
        lambda cik: _get(
            f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
        )
    )
    companies = []
    for r in rows:
        c = {k: (v.isoformat() if isinstance(v, dt.date) else v) for k, v in r.items()}
        if c["status"] in MISSED:
            later = {
                a
                for (a,) in con.execute(
                    "select adsh from stg_sec__submissions where cik = ? and filed_date >= ?",
                    [r["cik"], r["notice_date"]],
                ).fetchall()
            }
            try:
                c["miss_reason"], c["miss_example"] = miss_reason(
                    facts(r["cik"]), later, c["notice_date"], window_start
                )
                time.sleep(0.15)
            except (
                OSError,
                ValueError,
                KeyError,
            ) as exc:  # network or malformed API response
                c["miss_reason"], c["miss_example"] = (
                    "api_error",
                    {"error": f"{type(exc).__name__}"},
                )
        companies.append(c)
    n_dates, pairs, any_rate, amend_rate = con.execute(BASE_RATE_SQL).fetchone()
    flagged, with_notice = con.execute(PRECISION_SQL, list(cohort)).fetchone()
    result = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),  # noqa: UP017
        "question": "Of the companies that formally told investors not to rely on earlier statements (8-K Item 4.02), how many did the radar flag?",
        "filing_window": [window_start, window[1].isoformat()],
        "cohort_window": [cohort[0].isoformat(), cohort[1].isoformat()],
        "cohort": f"companies whose first Item 4.02 notice in the cohort window was filed between its first and last day; the window starts {lookback} days after the first filing in the data, so every company in it has that much earlier reporting to compare against",
        "flag_rule": "a material change (0.5% or more) in a 10-K or 10-Q filed on or after the notice, to a period that ended before the notice",
        "summary": summarize(companies),
        "base_rate": {
            "definition": "share of companies without any Item 4.02 notice that the same rule flags, evaluated at every notice date in the cohort",
            "notice_dates": n_dates,
            "company_date_pairs": pairs,
            "any_change_pct": round(100 * any_rate, 1),
            "amendment_change_pct": round(100 * amend_rate, 1),
        },
        "amendment_signal_precision": {
            "definition": "companies with a material change made in a 10-K/A or 10-Q/A filed in the cohort window, and how many of them filed an Item 4.02 notice",
            "companies_flagged": flagged,
            "with_item_402_notice": with_notice,
            "pct": _pct(with_notice, flagged),
        },
        "companies": companies,
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2) + "\n")
    s = result["summary"]
    print(
        f"recall {s['caught']}/{s['detectable']} ({s['recall_pct']}%), via amendment {s['caught_via_amendment']} "
        f"({s['amendment_recall_pct']}%); base rate any {result['base_rate']['any_change_pct']}%, "
        f"amendment {result['base_rate']['amendment_change_pct']}%"
    )
    return result


def verify(path: Path = RESULT) -> list[str]:
    """Recompute the summary from the published per-company rows; return every disagreement."""
    r = json.loads(Path(path).read_text())
    problems = []
    lo, hi = r.get("cohort_window") or (None, None)
    for c in r["companies"]:
        if lo and not lo <= c["notice_date"] <= hi:
            problems.append(
                f"{c['cik']}: notice {c['notice_date']} is outside the cohort window"
            )
        if c["status"] not in STATUSES:
            problems.append(f"{c['cik']}: unknown status {c['status']}")
        if c["status"] in MISSED and c.get("miss_reason") not in REASONS:
            problems.append(f"{c['cik']}: missed without a reason")
        if c["status"] in CAUGHT and not c.get("first_flag_date"):
            problems.append(f"{c['cik']}: caught without a flag date")
    expected = summarize(r["companies"])
    for k, v in expected.items():
        if r["summary"].get(k) != v:
            problems.append(
                f"summary.{k}: published {r['summary'].get(k)!r}, rows give {v!r}"
            )
    p = r["amendment_signal_precision"]
    if p["pct"] != _pct(p["with_item_402_notice"], p["companies_flagged"]):
        problems.append("amendment_signal_precision.pct does not match its counts")
    return problems


def main(argv: list[str]) -> int:
    cmd = argv[0] if argv else ""
    if cmd == "fetch":
        fetch(
            Path(
                argv[1]
                if len(argv) > 1
                else os.environ.get("RADAR_DATA", ROOT / "data")
            )
        )
        return 0
    if cmd == "measure":
        db = (
            argv[1]
            if len(argv) > 1
            else os.environ.get(
                "RADAR_DB", str(ROOT / "dbt" / "target" / "radar.duckdb")
            )
        )
        measure(db, Path(argv[2]) if len(argv) > 2 else RESULT)
        return 0
    if cmd == "verify":
        problems = verify(Path(argv[1]) if len(argv) > 1 else RESULT)
        print(
            "\n".join(problems)
            or "restatement recall: published summary matches its rows"
        )
        return 1 if problems else 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
