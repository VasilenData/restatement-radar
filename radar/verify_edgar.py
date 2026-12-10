"""Cross-check a sample of detected changes against SEC's independent XBRL company-facts API.

For each sampled change, both the original and the re-reported value must appear in
https://data.sec.gov/api/xbrl/companyfacts/CIK##########.json under the same accession numbers.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request
from pathlib import Path

import duckdb

UA = "restatement-radar research (vasilen.business@gmail.com)"


def company_facts(cik: int) -> dict:
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def found(facts: dict, tag: str, end: str, accn: str, amount: float) -> bool:
    for taxonomy in ("us-gaap", "srt"):
        units = facts.get("facts", {}).get(taxonomy, {}).get(tag, {}).get("units", {})
        # The quarterly data sets store per-share values with uom "USD"; the API files them as "USD/shares".
        for f in units.get("USD", []) + units.get("USD/shares", []):
            if (
                f.get("accn") == accn
                and f.get("end") == end
                and abs(f["val"] - amount) <= max(1, abs(amount) * 1e-9)
            ):
                return True
    return False


def main(db: str = "dbt/target/radar.duckdb", sample: str = "100") -> int:
    con = duckdb.connect(db, read_only=True)
    rows = con.sql(f"""select cik, tag, strftime(period_end, '%Y-%m-%d') as end_, previous_adsh, previous_amount,
                              adsh, amount, change_type
                       from fct_reported_changes where is_material
                       order by md5(fact_key || version_no) limit {int(sample)}""").fetchall()
    cache, results = {}, []
    for cik, tag, end, padsh, pamt, adsh, amt, ctype in rows:
        if cik not in cache:
            cache[cik] = company_facts(cik)
            time.sleep(0.15)  # stay well under SEC's 10 requests/second limit
        ok = found(cache[cik], tag, end, padsh, pamt) and found(
            cache[cik], tag, end, adsh, amt
        )
        results.append(
            {
                "cik": cik,
                "tag": tag,
                "period_end": end,
                "change_type": ctype,
                "original": [padsh, pamt],
                "rereported": [adsh, amt],
                "confirmed": ok,
            }
        )
    confirmed = sum(r["confirmed"] for r in results)
    summary = {
        "sampled": len(results),
        "confirmed_by_companyfacts_api": confirmed,
        "results": results,
    }
    Path("docs/data/edgar_crosscheck.json").write_text(json.dumps(summary, indent=2))
    print(
        f"{confirmed}/{len(results)} sampled material changes confirmed by the SEC company-facts API"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(*sys.argv[1:]))
