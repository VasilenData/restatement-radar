import json
import zipfile
from pathlib import Path

import duckdb
import pytest

from radar import ingest

FIX = Path(__file__).parent / "fixtures"
NUM_HEADER = "\t".join(ingest.CONTRACT["num"])


def make_quarter(root: Path, num_lines: list[str], header: str = NUM_HEADER) -> Path:
    q = root / "2025q3"
    q.mkdir(parents=True)
    sub = (FIX / "sec" / "2025q1" / "sub.txt").read_text().splitlines()[:2]
    (q / "sub.txt").write_text("\n".join(sub) + "\n")
    (q / "num.txt").write_text(header + "\n" + "\n".join(num_lines) + "\n")
    return root


def test_tab_inside_quoted_field_stays_one_field(tmp_path):
    edge = (FIX / "parser" / "edge_line.tsv").read_text().rstrip("\n")
    normal = (
        "0001869453-25-000040\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\t100.0000\t"
    )
    src = make_quarter(tmp_path / "src", [edge, normal])
    out = tmp_path / "out"
    ingest.main(["--data", str(out), "--from-dir", str(src)])
    m = json.loads((out / "manifest.json").read_text())["2025q3"]["num"]
    assert m == {
        "source_lines": 2,
        "accepted": 2,
        "quarantined": 0,
        "quarantine_reasons": {},
    }
    seg = duckdb.sql(
        f"select segments from read_parquet('{out}/parquet/num/*/*.parquet') "
        "where segments is not null"
    ).fetchone()[0]
    assert "\t" in seg


def test_broken_header_is_rejected_before_reading_rows(tmp_path):
    bad_header = NUM_HEADER.replace("value", "amount")
    src = make_quarter(tmp_path / "src", ["x"], header=bad_header)
    with pytest.raises(ValueError, match="header contract broken"):
        ingest.main(["--data", str(tmp_path / "out"), "--from-dir", str(src)])


def test_contract_violations_are_quarantined_with_reasons(tmp_path):
    # Synthetic rows, built to break one rule each.
    rows = [
        "0001869453-25-000040\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\t100.0\t",  # valid
        "0001869453-25-000040\tAssets\tus-gaap/2025\t2025-06-30\t0\tUSD\t\t\t100.0\t",  # bad_ddate
        "0001869453-25-000040\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\tn/a\t",  # bad_value
        "BADADSH\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\t1.0\t",  # bad_adsh
    ]
    src = make_quarter(tmp_path / "src", rows)
    out = tmp_path / "out"
    ingest.main(["--data", str(out), "--from-dir", str(src)])
    m = json.loads((out / "manifest.json").read_text())["2025q3"]["num"]
    assert m["accepted"] == 1 and m["quarantined"] == 3
    assert m["quarantine_reasons"] == {"bad_ddate": 1, "bad_value": 1, "bad_adsh": 1}


def test_rerun_on_unchanged_archive_is_skipped(tmp_path, capsys):
    q = FIX / "sec" / "2025q1"
    data = tmp_path / "data"
    raw = data / "raw"
    raw.mkdir(parents=True)
    with zipfile.ZipFile(raw / "2025q1.zip", "w") as z:
        for k in ("sub", "num"):
            z.write(q / f"{k}.txt", f"{k}.txt")
    ingest.main(["2025q1", "--data", str(data)])
    parquet = data / "parquet" / "num" / "quarter=2025q1" / "data.parquet"
    before = (parquet.stat().st_mtime_ns, parquet.read_bytes())
    ingest.main(["2025q1", "--data", str(data)])
    assert "unchanged input" in capsys.readouterr().out
    assert (parquet.stat().st_mtime_ns, parquet.read_bytes()) == before


def test_download_retries_after_a_cut_off_transfer(tmp_path, monkeypatch):
    import http.client
    import io

    from radar import ingest

    calls = []

    def fake_urlopen(req, timeout):
        calls.append(req.full_url)
        if len(calls) == 1:
            raise http.client.IncompleteRead(b"partial")
        return io.BytesIO(b"zip bytes")

    monkeypatch.setattr(ingest.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(ingest.time, "sleep", lambda s: None)
    dest = tmp_path / "2025q1.zip"
    assert ingest.download("2025q1", dest, attempts=2) == dest
    assert dest.read_bytes() == b"zip bytes"
    assert len(calls) == 2


def test_manifest_source_lines_equal_accepted_plus_quarantined(tmp_path):
    rows = [
        "0001869453-25-000040\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\t100.0\t",  # valid
        "BADADSH\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\t1.0\t",  # bad_adsh
    ]
    src = make_quarter(tmp_path / "src", rows)
    out = tmp_path / "out"
    ingest.main(["--data", str(out), "--from-dir", str(src)])
    m = json.loads((out / "manifest.json").read_text())["2025q3"]["num"]
    assert m["source_lines"] == 2
    assert m["source_lines"] == m["accepted"] + m["quarantined"]


def test_line_with_too_few_columns_aborts_the_load(tmp_path):
    # A line the CSV parser cannot map to the contract is never dropped silently.
    rows = [
        "0001869453-25-000040\tAssets\tus-gaap/2025\t20250630\t0\tUSD\t\t\t100.0\t",  # valid
        "0001869453-25-000040\tAssets",  # too few columns
    ]
    src = make_quarter(tmp_path / "src", rows)
    out = tmp_path / "out"
    with pytest.raises(ValueError, match="reconciliation failed|could not be parsed"):
        ingest.main(["--data", str(out), "--from-dir", str(src)])
    assert not (out / "manifest.json").exists()
