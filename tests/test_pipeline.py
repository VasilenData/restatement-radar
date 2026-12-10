"""Integration tests on a real-data fixture: 9 companies, every filing they made in 7 quarters."""

import csv
from collections import defaultdict
from itertools import pairwise
from pathlib import Path

from radar import equivalence

FIX = Path(__file__).parent / "fixtures" / "sec"
FORMS = {"10-K", "10-K/A", "10-Q", "10-Q/A"}
THRESHOLD = 0.005


def oracle_material_changes() -> set[tuple]:
    """Recompute material changes from the raw TSV files with the csv module only (no DuckDB, no dbt)."""
    subs, facts = {}, defaultdict(list)
    for q in sorted(FIX.iterdir()):
        with (q / "sub.txt").open(newline="") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                if r["form"] in FORMS:
                    subs[r["adsh"]] = r
        with (q / "num.txt").open(newline="") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                s = subs.get(r["adsh"])
                if (
                    s
                    and not r["segments"]
                    and not r["coreg"]
                    and r["uom"] == "USD"
                    and r["value"]
                    and r["version"].startswith(("us-gaap/", "srt/"))
                ):
                    key = (int(s["cik"]), r["tag"], r["ddate"], int(r["qtrs"]))
                    facts[key].append(
                        (s["filed"], s["accepted"], r["adsh"], float(r["value"]))
                    )
    changes = set()
    for key, versions in facts.items():
        versions.sort()
        for (_, _, _, prev), (_, _, adsh, cur) in pairwise(versions):
            if cur != prev and (prev == 0 or abs(cur - prev) / abs(prev) >= THRESHOLD):
                changes.add((*key, adsh))
    return changes


def test_dbt_build_passes_every_check(built):
    assert "ERROR=0" in built["dbt_log"] and "WARN=0" in built["dbt_log"]


def test_material_changes_match_independent_oracle(built):
    rows = (
        built["con"]
        .sql("""select cik, tag, strftime(period_end, '%Y%m%d'), duration_quarters, adsh
                               from fct_reported_changes where is_material""")
        .fetchall()
    )
    expected = oracle_material_changes()
    assert len(expected) > 100
    assert set(rows) == expected


def test_dupont_revenue_recast_after_separation(built):
    # DuPont's 2024 revenue as first reported (10-K, Feb 2025) and as re-reported (10-K, Feb 2026).
    r = (
        built["con"]
        .sql("""select previous_amount, amount, change_type from fct_reported_changes
                            where cik = 1666700 and tag = 'RevenueFromContractWithCustomerExcludingAssessedTax'
                              and period_end = date '2024-12-31' and duration_quarters = 4""")
        .fetchone()
    )
    assert r == (12386000000.0, 6719000000.0, "recast_in_later_report")


def test_amendment_with_thousandfold_error_is_flagged(built):
    n = (
        built["con"]
        .sql("""select count(*) from fct_reported_changes
                            where cik = 1845337 and tag = 'NetIncomeLoss' and change_type = 'scale_error'
                              and form = '10-K/A'""")
        .fetchone()[0]
    )
    assert n >= 1


def test_incremental_build_equals_full_rebuild(built):
    assert equivalence.main(str(built["data"])) == 0
