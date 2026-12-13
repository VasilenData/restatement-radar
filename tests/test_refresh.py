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
