"""Restatement Radar's weekly run as an Airflow 3 DAG.

Every step of radar/refresh.py is its own task, wired to the dependencies the pipeline declares in
radar.refresh.NEEDS (tests check the two match). The tasks run the project's own interpreter
(RADAR_PYTHON, which has dbt and DuckDB), so Airflow lives in a separate environment and its pinned
packages never meet dbt's. Step outputs pass between tasks through a per-run folder (RADAR_STATE).

- Steps that call the SEC (discover, ingest, notices, crosscheck) retry with exponential backoff.
- The seven gates run in one task with no retries: a failed gate fails the run and nothing is published.
- publish_site commits the refreshed data only when RADAR_GIT_PUSH=1 (the GitHub Actions run sets it);
  otherwise it is skipped, so a local run never pushes. On success it updates the open data API asset.

GitHub Actions starts it every Monday with `airflow dags test radar_weekly` (.github/workflows/refresh.yml).
The same file deploys unchanged to any Airflow 3 scheduler, where `schedule` takes over.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

REPO = Path(os.environ.get("RADAR_REPO", Path(__file__).resolve().parents[2]))
STATE_ROOT = os.environ.get("RADAR_STATE_ROOT", str(REPO / "data" / "airflow-state"))
OPEN_DATA_API = Asset(
    name="restatement_radar_open_data_api",
    uri="https://vasilendata.github.io/restatement-radar/api/v1/meta.json",
)

# Steps that call sec.gov get retries; everything else is deterministic and fails on the first error.
SEC_RETRIES = {"discover": 3, "ingest": 2, "notices": 3, "crosscheck": 2}
DEPENDS_ON = {
    "ingest": ["discover"],
    "dbt_build": ["ingest", "notices"],
    "equivalence": ["dbt_build"],
    "crosscheck": ["dbt_build"],
    "recall": ["dbt_build"],
    "export": ["equivalence", "crosscheck", "recall"],
    "publish": ["export"],
    "api_contract": ["publish"],
    "gates": ["api_contract"],
    "lineage_docs": ["gates"],
    "publish_site": ["gates", "lineage_docs"],
}
ENV = {
    "RADAR_STATE": STATE_ROOT + "/{{ run_id | replace(':', '-') | replace('+', '_') }}",
    "RADAR_ORCHESTRATOR": "airflow",
}
PY = '"${RADAR_PYTHON:-python}"'

with DAG(
    dag_id="radar_weekly",
    description="Rebuild Restatement Radar from the SEC, prove it, gate it, publish it",
    schedule="17 6 * * 1",  # Mondays 06:17 UTC, same as the GitHub Actions cron
    start_date=datetime(2026, 12, 28),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=30)},
    tags=["sec", "dbt", "duckdb", "open-data"],
    doc_md=__doc__,
) as dag:
    tasks: dict[str, BashOperator] = {}
    for step in [
        "discover",
        "ingest",
        "notices",
        "dbt_build",
        "equivalence",
        "crosscheck",
        "recall",
        "export",
        "publish",
        "api_contract",
    ]:
        tasks[step] = BashOperator(
            task_id=step,
            bash_command=f"{PY} -m radar.refresh step {step}",
            cwd=str(REPO),
            env=ENV,
            append_env=True,
            retries=SEC_RETRIES.get(step, 0),
            retry_delay=timedelta(
                seconds=int(os.environ.get("RADAR_RETRY_SECONDS", "60"))
            ),
            retry_exponential_backoff=2.0 if step in SEC_RETRIES else 0,
        )
    tasks["gates"] = BashOperator(
        task_id="gates",
        doc_md="Apply the seven gates, write docs/data/run.json; exit 1 on any failed gate.",
        bash_command=f"{PY} -m radar.refresh finalize",
        cwd=str(REPO),
        env=ENV,
        append_env=True,
    )
    tasks["lineage_docs"] = BashOperator(
        task_id="lineage_docs",
        doc_md="Static dbt docs for docs/lineage. Never blocks the data refresh.",
        bash_command=(
            "dbt docs generate --static --profiles-dir . "
            "&& mkdir -p ../docs/lineage && cp target/static_index.html ../docs/lineage/index.html "
            "|| echo 'dbt docs failed; the data refresh continues without them'"
        ),
        cwd=str(REPO / "dbt"),
        env=ENV,
        append_env=True,
    )
    tasks["publish_site"] = BashOperator(
        task_id="publish_site",
        doc_md="Commit and push docs/ (redeploys Pages). Skipped unless RADAR_GIT_PUSH=1.",
        # A command ending in ".sh" is read as a Jinja template file, so the path is quoted.
        bash_command='[ "${RADAR_GIT_PUSH:-0}" = 1 ] || exit 99; bash "scripts/publish_refresh.sh"',
        cwd=str(REPO),
        env=ENV,
        append_env=True,
        skip_on_exit_code=99,
        outlets=[OPEN_DATA_API],
    )
    for task_id, upstream in DEPENDS_ON.items():
        for up in upstream:
            tasks[up] >> tasks[task_id]
