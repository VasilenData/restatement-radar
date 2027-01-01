"""Recall against the SEC's Item 4.02 restatement notices: list building, miss reasons, the summary and its verifier."""

import csv
import datetime as dt
import json
import urllib.parse
from collections import defaultdict
from itertools import pairwise
from pathlib import Path

import pytest

from radar import restatements as rs

FIX = Path(__file__).parent / "fixtures"
FORMS = {"10-K", "10-K/A", "10-Q", "10-Q/A"}


def hit(adsh, ciks, items, date="2025-03-03", form="8-K"):
    return {
        "_source": {
            "adsh": adsh,
            "ciks": ciks,
            "items": items,
            "file_date": date,
            "form": form,
        }
    }


def test_list_keeps_only_item_402_and_one_row_per_filing_and_company():
    hits = [
        hit("a-1", ["0000000001"], ["4.02", "9.01"]),
        hit(
            "a-1", ["0000000001"], ["4.02", "9.01"]
        ),  # same filing found by a second phrasing
        hit(
            "b-2", ["0000000002", "0000000003"], ["4.02"], form="8-K/A"
        ),  # co-registrants
        hit(
            "c-3", ["0000000004"], ["2.02", "9.01"]
        ),  # mentions 4.02 in the text, files a different item
        hit("d-4", ["0000000005"], None),
    ]
    rows = rs.notices_from_hits(hits)
    assert sorted(rows) == [("a-1", 1), ("b-2", 2), ("b-2", 3)]
    assert rows[("b-2", 3)]["notice_form"] == "8-K/A"


def fake_search(total_hits):
    """Stands in for EDGAR full-text search: pages of 2 hits, honoring the from= offset."""
    calls = []

    def get(url):
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        calls.append(qs)
        start = int(qs["from"][0])
        return {
            "hits": {
                "total": {"value": len(total_hits)},
                "hits": total_hits[start : start + 2],
            }
        }

    return get, calls


def test_search_pages_until_every_hit_is_read(monkeypatch):
    monkeypatch.setattr(rs.time, "sleep", lambda s: None)
    hits = [hit(f"x-{i}", ["1"], ["4.02"]) for i in range(5)]
    get, calls = fake_search(hits)
    total, got = rs.search('"Item 4.02"', "2024-10-01", "2026-12-28", get)
    assert total == 5 and len(got) == 5
    assert [c["from"][0] for c in calls] == ["0", "2", "4"]
    assert calls[0]["forms"] == [
        "8-K"
    ]  # 8-K already includes 8-K/A in full-text search


def test_fetch_writes_the_list_and_the_published_copy(monkeypatch, tmp_path):
    monkeypatch.setattr(rs.time, "sleep", lambda s: None)
    get, _ = fake_search(
        [
            hit("a-1", ["7"], ["4.02"], "2025-05-01"),
            hit("b-2", ["8"], ["4.02"], "2025-02-01"),
        ]
    )
    published = tmp_path / "published.csv"
    info = rs.fetch(tmp_path, dt.date(2026, 12, 28), get, published)
    assert (
        info["source"] == "sec_full_text_search"
        and info["filings"] == 2
        and info["companies"] == 2
    )
    rows = list(csv.DictReader((tmp_path / "item_402_notices.csv").open()))
    assert [r["notice_adsh"] for r in rows] == ["b-2", "a-1"]  # sorted by date
    assert published.read_text() == (tmp_path / "item_402_notices.csv").read_text()


def test_fetch_falls_back_to_the_last_published_list_and_says_so(tmp_path):
    published = tmp_path / "published.csv"
    published.write_text(
        "notice_adsh,cik,notice_date,notice_form\na-1,7,2025-05-01,8-K\n"
    )

    def down(url):
        raise OSError("efts.sec.gov unavailable")

    (tmp_path / "data").mkdir()
    info = rs.fetch(tmp_path / "data", dt.date(2026, 12, 28), down, published)
    assert info["source"] == "last_published_list" and "unavailable" in info["error"]
    assert (
        tmp_path / "data" / "item_402_notices.csv"
    ).read_text() == published.read_text()


def test_fetch_without_a_published_list_fails_loudly(tmp_path):
    def down(url):
        raise OSError("down")

    with pytest.raises(OSError):
        rs.fetch(tmp_path, dt.date(2026, 12, 28), down, tmp_path / "missing.csv")


def facts(
    unit, original, restated, end="2024-09-30", restated_accn="0000000001-25-000009"
):
    return {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        unit: [
                            {
                                "start": "2024-07-01",
                                "end": end,
                                "val": original,
                                "accn": "0000000001-24-000003",
                                "form": "10-Q",
                                "filed": "2024-11-12",
                            },
                            {
                                "start": "2024-07-01",
                                "end": end,
                                "val": restated,
                                "accn": restated_accn,
                                "form": "10-Q/A",
                                "filed": "2025-06-02",
                            },
                        ]
                    }
                }
            }
        }
    }


LATER = {"0000000001-25-000009"}


def test_miss_explained_by_a_value_first_filed_before_the_window():
    reason, ex = rs.miss_reason(
        facts("USD", 100.0, 90.0), LATER, "2025-05-01", "2025-01-02"
    )
    assert reason == "original_before_window"
    assert ex["original"] == [100.0, "10-Q", "2024-11-12"] and ex["restated"] == [
        90.0,
        "10-Q/A",
        "2025-06-02",
    ]


def test_miss_explained_by_non_usd_values():
    assert (
        rs.miss_reason(facts("CAD", 100.0, 90.0), LATER, "2025-05-01", "2025-01-02")[0]
        == "non_usd_values"
    )


def test_non_usd_change_inside_the_window_still_explains_a_miss():
    # The radar keeps USD only, so a changed CAD value counts even when the original is in the window.
    f = facts("CAD", 100.0, 90.0)
    assert rs.miss_reason(f, LATER, "2025-05-01", "2024-01-02")[0] == "non_usd_values"
    # A USD value first filed inside the window was the radar's to compare, so it is no reason.
    f = facts("USD", 100.0, 90.0)
    assert rs.miss_reason(f, LATER, "2025-05-01", "2024-01-02")[0] == (
        "no_changed_value_found"
    )


@pytest.mark.parametrize(
    "kw",
    [
        {"restated": 100.0},  # re-reported unchanged
        {"restated": 100.4},  # below the 0.5% threshold
        {"restated": 90.0, "end": "2025-06-30"},  # period ended after the notice
        {
            "restated": 90.0,
            "restated_accn": "0000000001-25-000077",
        },  # not in a report filed after the notice
    ],
)
def test_no_reason_when_nothing_qualifies(kw):
    f = facts("USD", 100.0, kw.pop("restated"), **kw)
    assert rs.miss_reason(f, LATER, "2025-05-01", "2025-01-02") == (
        "no_changed_value_found",
        None,
    )


def company(cik, status, days=None, reason=None):
    caught = status in rs.CAUGHT
    return {
        "cik": cik,
        "status": status,
        "days_to_flag": days,
        "first_flag_date": "2025-06-01" if caught else None,
        **({"miss_reason": reason} if reason else {}),
    }


COMPANIES = [
    company(1, "caught_via_amendment", 10),
    company(2, "caught_via_later_report", 41),
    company(3, "caught_via_amendment", 20),
    company(4, "rereported_unchanged", reason="original_before_window"),
    company(5, "no_later_report"),
    company(6, "not_in_data"),
]


def test_summary_counts_only_companies_that_could_be_detected():
    s = rs.summarize(COMPANIES)
    assert (s["detectable"], s["caught"], s["missed"]) == (4, 3, 1)
    assert s["recall_pct"] == 75.0 and s["amendment_recall_pct"] == 50.0
    assert s["median_days_notice_to_flag"] == 20
    assert s["miss_reasons"]["original_before_window"] == 1


def published(tmp_path, companies=COMPANIES, **summary_over):
    r = {
        "summary": {**rs.summarize(companies), **summary_over},
        "amendment_signal_precision": {
            "companies_flagged": 179,
            "with_item_402_notice": 99,
            "pct": 55.3,
        },
        "companies": companies,
    }
    p = tmp_path / "recall.json"
    p.write_text(json.dumps(r))
    return p


def test_verifier_accepts_a_consistent_file(tmp_path):
    assert rs.verify(published(tmp_path)) == []


def test_verifier_catches_an_edited_headline(tmp_path):
    problems = rs.verify(published(tmp_path, recall_pct=95.0))
    assert problems == ["summary.recall_pct: published 95.0, rows give 75.0"]


def test_verifier_catches_a_miss_without_a_reason(tmp_path):
    rows = [*COMPANIES[:3], company(4, "nothing_rereported")]
    assert "4: missed without a reason" in rs.verify(published(tmp_path, rows))


def test_verifier_catches_a_notice_outside_the_cohort_window(tmp_path):
    rows = [dict(c, notice_date="2025-03-01") for c in COMPANIES]
    rows[3]["notice_date"] = "2024-12-31"
    p = published(tmp_path, rows)
    r = json.loads(p.read_text())
    r["cohort_window"] = ["2025-01-02", "2026-09-30"]
    p.write_text(json.dumps(r))
    assert rs.verify(p) == ["4: notice 2024-12-31 is outside the cohort window"]


def test_measure_refuses_a_mart_built_with_another_lookback(built, tmp_path):
    # The fixture mart is built with no lookback (conftest); production uses dbt_project.yml's value.
    assert rs.lookback_days() == 730
    with pytest.raises(ValueError, match="recall_lookback_days other than 730"):
        rs.measure(
            str(built["db"]), tmp_path / "r.json", facts=lambda cik: {}, lookback=730
        )
    assert not (tmp_path / "r.json").exists()


def test_published_result_passes_its_own_verifier():
    assert rs.verify(rs.RESULT) == []


def oracle_recall(con_window):
    """Classify the fixture companies from the raw TSVs with the csv module only (no DuckDB, no dbt)."""
    first, last = con_window
    subs, values = {}, defaultdict(list)
    for q in sorted((FIX / "sec").iterdir()):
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
                    values[key].append(
                        (s["filed"], s["accepted"], r["adsh"], float(r["value"]))
                    )
    ciks = {int(s["cik"]) for s in subs.values()}
    notices = {}
    with (FIX / "item_402_notices.csv").open() as f:
        for r in sorted(
            csv.DictReader(f), key=lambda r: (r["notice_date"], r["notice_adsh"])
        ):
            d = r["notice_date"].replace("-", "")
            if int(r["cik"]) in ciks and first <= d <= last:
                notices.setdefault(int(r["cik"]), d)
    out = {}
    for cik, d in notices.items():
        later = [s for s in subs.values() if int(s["cik"]) == cik and s["filed"] >= d]
        flags, changed, rereported = [], 0, 0
        for key, vs in values.items():
            if key[0] != cik or key[2] >= d:
                continue
            vs.sort()
            for (_, _, _, prev), (filed, _, adsh, cur) in pairwise(vs):
                if filed < d:
                    continue
                rereported += 1
                changed += cur != prev
                if cur != prev and (
                    prev == 0 or abs(cur - prev) / abs(prev) >= rs.THRESHOLD
                ):
                    flags.append((filed, subs[adsh]["form"].endswith("/A")))
        if not later:
            status = "no_later_report"
        elif any(a for _, a in flags):
            status = "caught_via_amendment"
        elif flags:
            status = "caught_via_later_report"
        elif changed:
            status = "changed_below_threshold"
        elif rereported:
            status = "rereported_unchanged"
        else:
            status = "nothing_rereported"
        first_flag = min(f for f, _ in flags) if flags else None
        out[cik] = (
            status,
            f"{first_flag[:4]}-{first_flag[4:6]}-{first_flag[6:]}"
            if first_flag
            else None,
        )
    return out


def test_recall_mart_matches_independent_oracle(built):
    con = built["con"]
    window = con.sql(
        "select strftime(min(filed_date), '%Y%m%d'), strftime(max(filed_date), '%Y%m%d') "
        "from stg_sec__submissions"
    ).fetchone()
    rows = con.sql(
        "select cik, status, strftime(first_flag_date, '%Y-%m-%d') from mart_restatement_recall "
        "where status <> 'not_in_data'"
    ).fetchall()
    mart = {cik: (status, flag) for cik, status, flag in rows}
    assert mart == oracle_recall(window)
    assert (
        len(mart) == 4
    )  # Compass Diversified, Next Bridge Hydrocarbons, FDCTech, SecureTech


def test_companies_outside_the_data_are_not_counted_as_misses(built):
    n = (
        built["con"]
        .sql(
            "select count(*) from mart_restatement_recall where status = 'not_in_data'"
        )
        .fetchone()[0]
    )
    assert (
        n > 100
    )  # the fixture holds 9 companies; every other notice filer is outside it
