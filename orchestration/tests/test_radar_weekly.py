"""The weekly DAG: same dependencies as the pipeline, retries where the SEC is called, nothing published
after a failed gate. Runs real Airflow 3 (`airflow dags test`) with a stand-in for the project interpreter,
so no SEC download, dbt build or git push happens. Needs Airflow (see the airflow job in ci.yml).
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

ROOT = Path(__file__).resolve().parents[2]
DAG_FILE = ROOT / "orchestration" / "dags" / "radar_weekly.py"
FAKE = Path(__file__).with_name("fake_radar.sh")
AIRFLOW = str(Path(sys.executable).with_name("airflow"))
sys.path.insert(0, str(ROOT))

from radar import refresh  # stdlib only at import time


def load_dag():
    spec = importlib.util.spec_from_file_location("radar_weekly", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


@pytest.fixture(scope="module")
def airflow_env(tmp_path_factory):
    home = tmp_path_factory.mktemp("airflow_home")
    repo = tmp_path_factory.mktemp("repo")  # tasks run here, never in the real checkout
    (repo / "dbt").mkdir()
    (repo / "scripts").mkdir()
    (repo / "scripts" / "publish_refresh.sh").write_text(
        "echo pushed > published.txt\n"
    )
    fakebin = tmp_path_factory.mktemp("bin")
    # Copied so it is executable whatever file mode git checked out.
    fake = fakebin / "fake_radar.sh"
    fake.write_text(FAKE.read_text())
    fake.chmod(0o755)
    (fakebin / "dbt").write_text('#!/bin/sh\necho dbt "$@"\n')
    (fakebin / "dbt").chmod(0o755)
    env = {
        **os.environ,
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(DAG_FILE.parent),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "RADAR_REPO": str(repo),
        "RADAR_PYTHON": str(fake),
        "RADAR_STATE_ROOT": str(home / "state"),
        "RADAR_RETRY_SECONDS": "1",
        "PATH": f"{fakebin}{os.pathsep}{os.environ['PATH']}",
    }
    env.pop("RADAR_GIT_PUSH", None)
    subprocess.run([AIRFLOW, "db", "migrate"], env=env, check=True, capture_output=True)
    return env, repo, home


def run_dag(airflow_env, **fake):
    env, _repo, home = airflow_env
    log = home / f"log-{len(list(home.glob('log-*')))}.txt"
    env = {**env, "FAKE_LOG": str(log), **fake}
    result = subprocess.run(
        [AIRFLOW, "dags", "test", "radar_weekly"],
        check=False,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    runs = json.loads(
        subprocess.run(
            [AIRFLOW, "dags", "list-runs", "radar_weekly", "-o", "json"],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    run_id = max(runs, key=lambda r: r["start_date"])["run_id"]
    states = json.loads(
        subprocess.run(
            [
                AIRFLOW,
                "tasks",
                "states-for-dag-run",
                "radar_weekly",
                run_id,
                "-o",
                "json",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    calls = log.read_text().split() if log.exists() else []
    return result.returncode, {s["task_id"]: s["state"] for s in states}, calls


def test_dag_has_exactly_the_pipeline_dependencies():
    dag = load_dag()
    for step, needs in refresh.NEEDS.items():
        assert dag.task_dict[step].upstream_task_ids == set(needs), step
    assert dag.task_dict["gates"].upstream_task_ids == {"api_contract"}
    assert dag.task_dict["publish_site"].upstream_task_ids == {"gates", "lineage_docs"}
    assert set(dag.task_dict) == set(refresh.STEPS) | {
        "gates",
        "lineage_docs",
        "publish_site",
    }


def test_schedule_retries_and_published_asset():
    dag = load_dag()
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.timetable.expression == "17 6 * * 1"
    for step in ("discover", "ingest", "notices", "crosscheck"):
        assert dag.task_dict[step].retries >= 2, step  # these call sec.gov
    for step in (
        "dbt_build",
        "equivalence",
        "export",
        "publish",
        "api_contract",
        "gates",
    ):
        assert dag.task_dict[step].retries == 0, (
            step
        )  # deterministic: retrying hides real faults
    uris = [a.uri for a in dag.task_dict["publish_site"].outlets]
    assert uris == ["https://vasilendata.github.io/restatement-radar/api/v1/meta.json"]


def test_full_run_follows_the_dependencies_and_retries_a_flaky_sec_call(airflow_env):
    code, states, calls = run_dag(airflow_env, FAKE_FLAKY="notices")
    assert code == 0
    assert calls.count("notices") == 2  # failed once, retried, then passed
    first = {name: calls.index(name) for name in reversed(calls)}
    for step, needs in refresh.NEEDS.items():
        assert all(first[n] < calls.index(step, first[step]) for n in needs), step
    assert calls[-1] == "finalize"
    assert states["gates"] == "success"
    assert (
        states["publish_site"] == "skipped"
    )  # RADAR_GIT_PUSH is not set: never push from a test
    assert not (airflow_env[1] / "published.txt").exists()


def test_failed_gate_publishes_nothing(airflow_env):
    code, states, _calls = run_dag(airflow_env, FAKE_FAIL="finalize")
    assert code == 1
    assert states["gates"] == "failed"
    assert states["lineage_docs"] == "upstream_failed"
    assert states["publish_site"] == "upstream_failed"


def test_sec_step_that_keeps_failing_stops_everything_after_it(airflow_env):
    code, states, calls = run_dag(airflow_env, FAKE_FAIL="crosscheck")
    assert code == 1
    assert calls.count("crosscheck") == 3  # first try plus 2 retries
    assert "export" not in calls and "finalize" not in calls
    assert states["export"] == "upstream_failed"
    assert states["publish_site"] == "upstream_failed"


def test_publish_runs_only_when_asked(airflow_env):
    code, states, _ = run_dag(airflow_env, RADAR_GIT_PUSH="1")
    assert code == 0
    assert states["publish_site"] == "success"
    assert (airflow_env[1] / "published.txt").read_text().strip() == "pushed"
