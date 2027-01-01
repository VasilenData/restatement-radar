import os
import shutil
import subprocess
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"


@pytest.fixture(scope="session")
def built(tmp_path_factory):
    """Land the real-data fixture and run the full dbt build once for the session."""
    from radar import ingest

    data = tmp_path_factory.mktemp("data")
    assert ingest.main(["--data", str(data), "--from-dir", str(FIXTURES / "sec")]) == 0
    # The SEC's Item 4.02 notice list as fetched on 2026-12-28 (radar/restatements.py fetch).
    shutil.copyfile(FIXTURES / "item_402_notices.csv", data / "item_402_notices.csv")
    db = data / "radar.duckdb"
    env = {**os.environ, "RADAR_DATA": str(data), "RADAR_DB": str(db)}
    # The fixture holds 7 quarters, so no notice in it has two years of earlier filings before it.
    # Build the recall mart with no lookback here; the unit test recall_cohort_needs_two_years_of_history
    # holds the production rule (730 days, dbt_project.yml).
    r = subprocess.run(
        [
            "dbt",
            "build",
            "--profiles-dir",
            ".",
            "--target-path",
            str(data / "target"),
            "--vars",
            "{recall_lookback_days: 0}",
        ],
        cwd=ROOT / "dbt",
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0, r.stdout[-4000:]
    con = duckdb.connect(str(db), read_only=True)
    yield {"data": data, "db": db, "con": con, "dbt_log": r.stdout}
    con.close()
