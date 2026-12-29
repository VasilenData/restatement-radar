import datetime as dt

import pytest

from radar import quarters, refresh


def log(**over):
    base = {
        "source_rows": 1000,
        "quarantined_rows": 0,
        "quarter_rows": {"2025q1": 600, "2025q2": 400},
        "dbt": {"pass": 32, "warn": 0, "error": 0},
        "equivalence": {"rows": 10, "digest": "abc", "identical": True},
        "crosscheck": {"sampled": 100, "confirmed": 92},
        "restatement_recall": {
            "detectable": 175,
            "caught": 160,
            "source": "sec_full_text_search",
        },
        "api": {
            "pass": True,
            "counts": {"parquet_rows": 120, "company_files": 9, "sampled_companies": 9},
            "problems": [],
        },
    }
    base.update(over)
    return base


def test_healthy_run_passes_every_gate():
    g = refresh.gates(log(), {"quarter_rows": {"2025q1": 600}})
    assert all(v["pass"] for v in g.values()), g


@pytest.mark.parametrize(
    "over,previous,gate",
    [
        ({"quarantined_rows": 2}, None, "quarantine"),
        ({"dbt": {"pass": 31, "warn": 0, "error": 1}}, None, "dbt"),
        ({}, {"quarter_rows": {"2025q1": 599}}, "volume"),
        (
            {"equivalence": {"rows": 10, "digest": "abc", "identical": False}},
            None,
            "equivalence",
        ),
        ({"crosscheck": {"sampled": 100, "confirmed": 84}}, None, "crosscheck"),
        ({"crosscheck": {"sampled": 0, "confirmed": 0}}, None, "crosscheck"),
        (
            {"restatement_recall": {"detectable": 175, "caught": 139}},
            None,
            "restatement_recall",
        ),
        (
            {"restatement_recall": {"detectable": 0, "caught": 0}},
            None,
            "restatement_recall",
        ),
        (
            {
                "api": {
                    "pass": False,
                    "counts": {},
                    "problems": ["meta.json: sha256 mismatch"],
                }
            },
            None,
            "api_contract",
        ),
    ],
)
def test_each_gate_fails_on_its_own_problem(over, previous, gate):
    g = refresh.gates(log(**over), previous)
    assert [k for k, v in g.items() if not v["pass"]] == [gate]


def test_new_quarter_is_not_a_volume_change():
    g = refresh.gates(log(), {"quarter_rows": {"2025q1": 600}})
    assert g["volume"]["pass"]


def test_quarter_range_crosses_year_end():
    assert quarters.quarter_range("2025q3", dt.date(2026, 2, 1)) == [
        "2025q3",
        "2025q4",
        "2026q1",
    ]


def test_newest_quarter_may_be_unpublished():
    published = {"2025q1", "2025q2"}
    got = quarters.available(
        "2025q1",
        dt.date(2025, 8, 1),
        lambda url: url.rsplit("/", 1)[1][:6] in published,
    )
    assert got == ["2025q1", "2025q2"]


def test_gap_in_published_quarters_stops_the_run():
    published = {"2025q1", "2025q3"}
    with pytest.raises(RuntimeError, match="gap"):
        quarters.available(
            "2025q1",
            dt.date(2025, 8, 1),
            lambda url: url.rsplit("/", 1)[1][:6] in published,
        )


def test_export_is_byte_identical_across_runs(built, tmp_path):
    from radar import export

    for name in ("a", "b"):
        assert (
            export.main(
                str(built["db"]),
                str(tmp_path / name),
                str(built["data"] / "manifest.json"),
            )
            == 0
        )
    for f in ("summary.json", "headline_changes.json"):
        assert (tmp_path / "a" / f).read_bytes() == (tmp_path / "b" / f).read_bytes()


def test_export_order_is_fully_determined():
    """Rows tie on company, tag and period when quarters differ; the sort must include the full fact key."""
    import inspect

    from radar import export

    src = inspect.getsource(export.main)
    order = src[src.index("order by d.company_name") :].split('"""')[0]
    for col in (
        "c.tag",
        "c.period_end",
        "c.duration_quarters",
        "c.cik",
        "c.version_no",
    ):
        assert col in order, col


def test_empty_download_fails_loudly():
    """An empty SEC download has no rows, no sampled changes and no dbt passes: the run must not pass."""
    empty = log(
        source_rows=0,
        quarantined_rows=0,
        quarter_rows={"2025q1": 0, "2025q2": 0},
        dbt={"pass": 0, "warn": 0, "error": 0},
        equivalence={"rows": 0, "digest": "e3b0c442", "identical": True},
        crosscheck={"sampled": 0, "confirmed": 0},
    )
    g = refresh.gates(empty, {"quarter_rows": {"2025q1": 600, "2025q2": 400}})
    failed = {k for k, v in g.items() if not v["pass"]}
    assert {"dbt", "volume", "crosscheck"} <= failed


def test_truncated_quarter_fails_the_volume_gate_and_names_it():
    truncated = log(quarter_rows={"2025q1": 300, "2025q2": 400}, source_rows=700)
    g = refresh.gates(truncated, {"quarter_rows": {"2025q1": 600, "2025q2": 400}})
    assert not g["volume"]["pass"]
    assert "2025q1" in g["volume"]["detail"]
    assert "(600, 300)" in g["volume"]["detail"]


def test_missing_dbt_summary_counts_as_a_failed_build():
    """refresh.main records pass=0 error=1 when dbt prints no summary line; that must fail the dbt gate."""
    g = refresh.gates(log(dbt={"pass": 0, "warn": 0, "error": 1}), None)
    assert not g["dbt"]["pass"]


def test_gate_failure_makes_the_run_exit_nonzero(monkeypatch, tmp_path):
    """The workflow alerts only when the step fails, so a failed gate has to return exit code 1."""
    import json

    out = tmp_path / "out"
    out.mkdir()
    data = tmp_path / "data"
    data.mkdir()
    (data / "manifest.json").write_text(
        json.dumps({"2025q1": {"num": {"source_lines": 0}}})
    )
    (out / "summary.json").write_text(
        json.dumps(
            {
                "source_rows": 0,
                "quarantined_rows": 0,
                "material_changes": 0,
                "companies_with_material_change": 0,
            }
        )
    )
    (out / "edgar_crosscheck.json").write_text(
        json.dumps({"sampled": 0, "confirmed_by_companyfacts_api": 0})
    )
    (out / "restatement_recall.json").write_text(
        json.dumps(
            {
                "summary": {
                    "detectable": 0,
                    "caught": 0,
                    "recall_pct": None,
                    "amendment_recall_pct": None,
                }
            }
        )
    )
    eq = {"identical": True, "full_refresh": {"rows": 0, "digest": "x"}}

    def fake_run(cmd, cwd=None, env=None):
        if cmd[0] == "dbt":
            return "PASS=0 WARN=0 ERROR=0"
        if "radar.restatements" in cmd:
            return (
                json.dumps({"source": "sec_full_text_search"}) if "fetch" in cmd else ""
            )
        return json.dumps(eq)

    from radar import publish

    monkeypatch.setattr(refresh, "run", fake_run)
    monkeypatch.setattr(refresh, "OUT", out)
    monkeypatch.setattr(
        publish,
        "build",
        lambda *a, **k: {
            "new_since_previous": None,
            "withdrawn_since_previous": None,
            "label_source": "x",
        },
    )
    monkeypatch.setattr(
        publish, "check", lambda *a, **k: {"pass": True, "counts": {}, "problems": []}
    )
    monkeypatch.setattr(quarters, "available", lambda *a, **k: ["2025q1"])
    monkeypatch.setenv("RADAR_DATA", str(data))
    monkeypatch.setenv("RADAR_DB", str(tmp_path / "radar.duckdb"))

    assert refresh.main() == 1
    run_log = json.loads((out / "run.json").read_text())
    assert run_log["status"] == "fail"
    assert not run_log["gates"]["restatement_recall"]["pass"]
    assert run_log["gates"]["api_contract"]["pass"]
    assert not (out / "runs.json").exists()
