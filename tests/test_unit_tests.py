"""The dbt unit tests in dbt/models/unit_tests.yml must catch a broken rule, not just pass.

Each case copies the dbt project, breaks one rule in the SQL the way a careless edit would,
and runs only the unit tests against a copy of the session warehouse. The named unit test
has to fail. The unchanged project has to pass all of them (checked in the build log).
"""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
UNIT_TESTS = [
    "classifies_each_kind_of_change",
    "orders_versions_by_filing_time",
    "incremental_run_rebuilds_only_touched_facts",
    "keeps_only_comparable_us_dollar_values",
    "keeps_only_periodic_reports",
    "recall_cohort_needs_two_years_of_history",
]

# (model file, original text, broken text, unit test that must fail)
MUTATIONS = [
    pytest.param(
        "marts/fct_reported_changes.sql",
        ">= {{ var('materiality_threshold') }}",
        "> {{ var('materiality_threshold') }}",
        "classifies_each_kind_of_change",
        id="exactly-0.5pct-no-longer-material",
    ),
    pytest.param(
        "marts/fct_reported_changes.sql",
        "\n        when abs(change_pct) < {{ var('materiality_threshold') }} then 'minor'"
        "\n        when is_amendment then 'amendment'",
        "\n        when is_amendment then 'amendment'"
        "\n        when abs(change_pct) < {{ var('materiality_threshold') }} then 'minor'",
        "classifies_each_kind_of_change",
        id="amendment-checked-before-minor",
    ),
    pytest.param(
        "marts/fct_reported_changes.sql",
        "\n             and abs(log_ratio - round(log_ratio)) < 0.0005",
        "",
        "classifies_each_kind_of_change",
        id="scale-error-without-exact-power-of-ten",
    ),
    pytest.param(
        "marts/fct_reported_changes.sql",
        "in (-6, -3, 3, 6)",
        "in (3, 6)",
        "classifies_each_kind_of_change",
        id="downward-scale-errors-missed",
    ),
    pytest.param(
        "marts/fct_fact_versions.sql",
        "order by filed_date, accepted_at, adsh",
        "order by filed_date, adsh",
        "orders_versions_by_filing_time",
        id="same-day-filings-ignore-acceptance-time",
    ),
    pytest.param(
        "marts/fct_fact_versions.sql",
        "where source_quarter > (select max(source_quarter) from {{ this }})",
        "where source_quarter >= (select max(source_quarter) from {{ this }})",
        "incremental_run_rebuilds_only_touched_facts",
        id="incremental-rebuilds-last-loaded-quarter",
    ),
    pytest.param(
        "staging/stg_sec__numbers.sql",
        "where segments is null\n  and coreg is null\n  and ",
        "where ",
        "keeps_only_comparable_us_dollar_values",
        id="segment-and-coregistrant-values-kept",
    ),
    pytest.param(
        "staging/stg_sec__submissions.sql",
        "where form in ('10-K', '10-K/A', '10-Q', '10-Q/A')",
        "where form is not null",
        "keeps_only_periodic_reports",
        id="non-periodic-forms-kept",
    ),
    pytest.param(
        "marts/mart_restatement_recall.sql",
        "{{ dbt.dateadd('day', var('recall_lookback_days'), 'min(filed_date)') }} as cohort_start",
        "min(filed_date) as cohort_start",
        "recall_cohort_needs_two_years_of_history",
        id="recall-cohort-without-lookback",
    ),
    pytest.param(
        "marts/mart_restatement_recall.sql",
        "    cross join window_bounds w\n    where n.notice_date between w.cohort_start and w.last_filed\n),\n\nnotices as (\n    select cik, notice_date, notice_adsh, notice_form, notices_in_window\n    from ranked\n    where rn = 1\n",
        "    cross join window_bounds w\n),\n\nnotices as (\n    select cik, notice_date, notice_adsh, notice_form, notices_in_window\n    from ranked, window_bounds w\n    where rn = 1 and notice_date between w.cohort_start and w.last_filed\n",
        "recall_cohort_needs_two_years_of_history",
        id="first-notice-ranked-before-the-cohort-window",
    ),
]


def test_every_unit_test_passed_in_the_build(built):
    log = built["dbt_log"]
    for name in UNIT_TESTS:
        assert re.search(rf"PASS \S+::{name}\b", log), (
            f"{name} did not pass in dbt build"
        )


@pytest.mark.parametrize("path, original, broken, must_fail", MUTATIONS)
def test_unit_tests_catch_a_broken_rule(
    built, tmp_path, path, original, broken, must_fail
):
    project = tmp_path / "dbt"
    shutil.copytree(
        ROOT / "dbt",
        project,
        ignore=shutil.ignore_patterns("target", "logs", "dbt_packages", "*.duckdb"),
    )
    sql = project / "models" / path
    text = sql.read_text()
    assert text.count(original) == 1, f"mutation anchor not found once in {path}"
    sql.write_text(text.replace(original, broken))

    db = tmp_path / "radar.duckdb"
    # Unit tests read their input column types from the built tables.
    shutil.copyfile(built["db"], db)
    env = {**os.environ, "RADAR_DATA": str(built["data"]), "RADAR_DB": str(db)}
    r = subprocess.run(
        [
            "dbt",
            "test",
            "--select",
            "test_type:unit",
            "--profiles-dir",
            ".",
            "--target-path",
            str(tmp_path / "t"),
        ],
        cwd=project,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    tail = r.stdout[-3000:]
    assert r.returncode != 0, f"no unit test failed after breaking {path}:\n{tail}"
    assert re.search(rf"FAIL \d+ \S+::{must_fail}\b", r.stdout), tail
    others = [n for n in UNIT_TESTS if n != must_fail]
    assert all(re.search(rf"PASS \S+::{n}\b", r.stdout) for n in others), tail
