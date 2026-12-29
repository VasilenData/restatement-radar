"""The open data API and alert feeds (radar/publish.py), built from the real-data fixture warehouse."""

import csv
import gzip
import hashlib
import io
import json
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

import duckdb
import pytest

from radar import publish

ATOM = "{http://www.w3.org/2005/Atom}"


def build(built, out, today="2026-12-29"):
    return publish.build(
        str(built["db"]), str(out), str(built["data"]), today=today, fetch_tickers=False
    )


def hashes(root: Path) -> dict[str, str]:
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


@pytest.fixture
def published(built, tmp_path):
    out = tmp_path / "docs"
    meta = build(built, out)
    return {"out": out, "api": out / "api" / "v1", "feeds": out / "feeds", "meta": meta}


def test_published_api_passes_its_contract(built, published):
    r = publish.check(str(built["db"]), str(published["out"]))
    assert r["pass"], r["problems"]
    mart = (
        built["con"]
        .execute("select count(*) from fct_reported_changes where is_material")
        .fetchone()[0]
    )
    companies = built["con"].execute("select count(*) from dim_companies").fetchone()[0]
    c = r["counts"]
    assert mart > 0
    assert (
        c["parquet_rows"]
        == c["parquet_distinct_ids"]
        == c["csv_rows"]
        == c["company_file_changes"]
        == mart
    )
    assert c["company_files"] == c["feed_files"] == companies
    assert c["sample_mismatches"] == 0 and c["sampled_companies"] > 0
    assert published["meta"]["first_publication"] is True
    assert published["meta"]["new_since_previous"] is None


def test_every_change_id_is_unique_and_stable_across_formats(published):
    con = duckdb.connect()
    ids = [
        i
        for (i,) in con.execute(
            f"select change_id from read_parquet('{published['api'] / 'changes.parquet'}')"
        ).fetchall()
    ]
    assert len(ids) == len(set(ids))
    with gzip.open(published["api"] / "changes.csv.gz", "rt", newline="") as f:
        csv_ids = [r["change_id"] for r in csv.DictReader(f)]
    assert sorted(csv_ids) == sorted(ids)
    in_files = [
        ch["id"]
        for p in (published["api"] / "companies").glob("*.json")
        for ch in json.loads(p.read_text())["changes"]
    ]
    assert sorted(in_files) == sorted(ids)


def test_build_is_byte_for_byte_reproducible(built, tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    build(built, a)
    build(built, b)
    assert hashes(a) == hashes(b)


def test_first_published_survives_a_later_refresh(built, published):
    meta = build(built, published["out"], today="2027-01-04")
    assert meta["first_publication"] is False
    assert meta["new_since_previous"] == 0 and meta["withdrawn_since_previous"] == 0
    con = duckdb.connect()
    days = con.execute(
        f"select distinct first_published from read_parquet('{published['api'] / 'changes.parquet'}')"
    ).fetchall()
    assert [str(d) for (d,) in days] == ["2026-12-29"]
    latest = json.loads((published["api"] / "latest.json").read_text())
    assert latest["new_changes"] == 0 and latest["changes"] == []
    # the feed rolls: a quiet week keeps the earlier items instead of going empty
    entries = (
        ET.parse(published["feeds"] / "latest.xml").getroot().findall(f"{ATOM}entry")
    )
    assert entries


def test_a_change_missing_from_the_previous_publication_is_reported_as_new(
    built, published
):
    parquet = published["api"] / "changes.parquet"
    con = duckdb.connect()
    dropped = [
        i
        for (i,) in con.execute(
            f"select change_id from read_parquet('{parquet}') order by change_id limit 3"
        ).fetchall()
    ]
    con.execute(
        f"copy (select * from read_parquet('{parquet}') where change_id not in {tuple(dropped)}) "
        f"to '{parquet}.tmp' (format parquet)"
    )
    Path(f"{parquet}.tmp").replace(parquet)

    meta = build(built, published["out"], today="2027-01-04")
    assert meta["new_since_previous"] == 3
    latest = json.loads((published["api"] / "latest.json").read_text())
    assert sorted(ch["id"] for ch in latest["changes"]) == sorted(dropped)
    assert all(ch["first_published"] == "2027-01-04" for ch in latest["changes"])
    newest = ET.parse(published["feeds"] / "latest.xml").getroot().find(f"{ATOM}entry")
    assert newest.find(f"{ATOM}updated").text.startswith("2027-01-04")


def test_a_withdrawn_change_is_counted(built, published):
    parquet = published["api"] / "changes.parquet"
    con = duckdb.connect()
    con.execute(
        f"copy (select * from read_parquet('{parquet}') union all "
        f"select * replace ('ffffffffffffffff' as change_id) from (select * from read_parquet('{parquet}') limit 1)) "
        f"to '{parquet}.tmp' (format parquet)"
    )
    Path(f"{parquet}.tmp").replace(parquet)
    meta = build(built, published["out"], today="2027-01-04")
    assert meta["withdrawn_since_previous"] == 1


def test_checksum_tampering_is_caught(built, published):
    p = published["api"] / "changes.csv.gz"
    p.write_bytes(p.read_bytes() + b"\0")
    r = publish.check(str(built["db"]), str(published["out"]))
    assert not r["pass"]
    assert any("changes.csv.gz" in x for x in r["problems"])


def test_a_missing_company_file_is_caught(built, published):
    next((published["api"] / "companies").glob("*.json")).unlink()
    r = publish.check(str(built["db"]), str(published["out"]))
    assert not r["pass"]


def test_an_edited_amount_is_caught_by_the_rederivation(built, published):
    # Counts and checksums stay the same when an amount inside a company file is edited, so only the field-by-field
    # re-derivation from the warehouse can catch it. Edit every company file so whichever companies are sampled differ.
    edited = 0
    for p in (published["api"] / "companies").glob("*.json"):
        doc = json.loads(p.read_text())
        if doc["changes"]:
            doc["changes"][0]["after"]["amount"] += 1
            p.write_text(json.dumps(doc))
            edited += 1
    assert edited
    r = publish.check(str(built["db"]), str(published["out"]))
    assert not r["pass"]
    assert r["counts"]["sample_mismatches"] == r["counts"]["sampled_companies"] > 0
    assert r["counts"]["parquet_rows"] == r["counts"]["company_file_changes"]


def test_files_match_their_published_json_schemas(published):
    import jsonschema

    fc = jsonschema.FormatChecker()
    schemas = {
        p.name.split(".")[0]: json.loads(p.read_text())
        for p in (published["api"] / "schema").glob("*.json")
    }
    assert set(schemas) == {"company", "companies", "latest", "meta"}
    for name in ("companies", "latest", "meta"):
        jsonschema.validate(
            json.loads((published["api"] / f"{name}.json").read_text()),
            schemas[name],
            format_checker=fc,
        )
    for p in list((published["api"] / "companies").glob("*.json"))[:50]:
        jsonschema.validate(
            json.loads(p.read_text()), schemas["company"], format_checker=fc
        )


def test_feeds_are_well_formed_atom_with_sec_links(published):
    feeds = list((published["feeds"] / "companies").glob("*.xml")) + [
        published["feeds"] / "latest.xml"
    ]
    for p in feeds:
        root = ET.parse(p).getroot()
        assert root.tag == f"{ATOM}feed"
        assert root.find(f"{ATOM}id").text and root.find(f"{ATOM}updated").text
        entries = root.findall(f"{ATOM}entry")
        ids = [e.find(f"{ATOM}id").text for e in entries]
        assert len(ids) == len(set(ids))
        assert (
            len(entries) <= publish.COMPANY_FEED_MAX_FILINGS or p.name == "latest.xml"
        )
        for e in entries:
            assert (
                e.find(f"{ATOM}link")
                .get("href")
                .startswith("https://www.sec.gov/Archives/edgar/data/")
            )


def test_label_is_the_one_most_taxonomy_years_agree_on(tmp_path):
    rows = [
        [
            "tag",
            "version",
            "custom",
            "abstract",
            "datatype",
            "iord",
            "crdr",
            "tlabel",
            "doc",
        ],
        [
            "ShareBasedCompensation",
            "us-gaap/2024",
            "0",
            "0",
            "monetary",
            "D",
            "D",
            "Share-Based Payment Arrangement, Noncash Expense",
            "",
        ],
        [
            "ShareBasedCompensation",
            "us-gaap/2025",
            "0",
            "0",
            "monetary",
            "D",
            "D",
            "Share-Based Payment Arrangement, Noncash Expense",
            "",
        ],
        [
            "ShareBasedCompensation",
            "us-gaap/2026",
            "0",
            "0",
            "monetary",
            "D",
            "D",
            "Stock issued for compensation - RSUs",
            "",
        ],
        ["Revenues", "us-gaap/2025", "0", "0", "monetary", "D", "C", "Revenues", ""],
        ["Revenues", "us-gaap/2026", "0", "0", "monetary", "D", "C", "Revenue", ""],
        [
            "MyCustomTag",
            "0000000001-26-000001",
            "1",
            "0",
            "monetary",
            "D",
            "C",
            "A filer's own tag",
            "",
        ],
    ]
    buf = io.StringIO()
    csv.writer(buf, delimiter="\t", lineterminator="\n").writerows(rows)
    (tmp_path / "raw").mkdir()
    with zipfile.ZipFile(tmp_path / "raw" / "2026q3.zip", "w") as z:
        z.writestr("tag.txt", buf.getvalue())
    labels, source = publish.official_labels(tmp_path)
    assert (
        labels["ShareBasedCompensation"]
        == "Share-Based Payment Arrangement, Noncash Expense"
    )
    assert labels["Revenues"] == "Revenues"  # a tie goes to the oldest taxonomy year
    assert "MyCustomTag" not in labels
    assert source.startswith("SEC tag.txt (2026q3)")


def test_without_sec_archives_labels_come_from_the_tag_name(tmp_path):
    assert publish.official_labels(tmp_path) == ({}, "derived from the tag name")
    assert publish.humanize("NetIncomeLoss") == "Net income loss"
    assert (
        publish.humanize("IncomeTaxExpenseBenefitUSA")
        == "Income tax expense benefit USA"
    )
