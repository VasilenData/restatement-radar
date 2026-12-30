"""Scheduled refresh: find the published SEC quarters, rebuild everything, check it, publish it, log it.

Steps: discover quarters, ingest (cached downloads are reused), fetch the SEC's Item 4.02 restatement notices,
dbt build, incremental-vs-full proof, SEC company-facts cross-check, recall against the notices, export for the
explorer, publish the open data API and alert feeds. Each step is timed. The run fails if any gate fails:

- quarantine: at most 0.1% of source rows rejected by the contract
- dbt: every model and data test passes
- volume: a quarter seen in an earlier run has exactly the same row count (published quarters do not change)
- equivalence: the incremental build equals a full rebuild
- cross-check: at least 85% of sampled material changes are confirmed by the SEC company-facts API
- restatement recall: the radar flags at least 80% of the companies that filed an Item 4.02 notice and
  re-reported afterwards (the SEC's own list, independent of the radar)
- api contract: every published API file matches its JSON Schema and its checksum, the Parquet, CSV, per-company
  files, index and feeds all hold exactly the warehouse's material changes, and 25 seeded-random companies
  re-derived from the warehouse match their published file field by field

Every Monday the steps run as tasks of the Airflow 3 DAG in orchestration/dags/radar_weekly.py
(`python -m radar.refresh step NAME`, then `finalize` for the gates); `python -m radar.refresh` runs the same
steps in one process.

The run log goes to docs/data/run.json (latest) and docs/data/runs.json (last 26 runs), which the explorer shows.
The API goes to docs/api/v1 and the Atom feeds to docs/feeds (see radar/publish.py).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "data"
KEEP_RUNS = 26
MAX_QUARANTINE_SHARE = 0.001
MIN_CONFIRMED_SHARE = 0.85
MIN_RECALL_SHARE = 0.80


def run(cmd: list[str], cwd: Path = ROOT, env: dict | None = None) -> str:
    r = subprocess.run(
        cmd,
        cwd=cwd,
        env={**os.environ, **(env or {})},
        capture_output=True,
        text=True,
        check=False,
    )
    if r.returncode:
        raise RuntimeError(f"{' '.join(cmd)} failed:\n{(r.stdout + r.stderr)[-3000:]}")
    return r.stdout


def now_utc() -> str:
    # dt.UTC needs Python 3.11; CI also runs 3.10.
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: UP017


def gates(log: dict, previous: dict | None) -> dict:
    """Pure checks on a finished run log, so they can be tested without a network or a warehouse."""
    g = {}
    share = log["quarantined_rows"] / max(log["source_rows"], 1)
    g["quarantine"] = {
        "pass": share <= MAX_QUARANTINE_SHARE,
        "detail": f"{log['quarantined_rows']} rows ({share:.4%})",
    }
    d = log["dbt"]
    g["dbt"] = {
        "pass": d["error"] == 0 and d["pass"] > 0,
        "detail": f"PASS={d['pass']} ERROR={d['error']}",
    }
    before = (previous or {}).get("quarter_rows", {})
    moved = {
        q: (before[q], n)
        for q, n in log["quarter_rows"].items()
        if q in before and before[q] != n
    }
    g["volume"] = {
        "pass": not moved,
        "detail": "unchanged for quarters seen before"
        if not moved
        else f"row counts changed: {moved}",
    }
    e = log["equivalence"]
    g["equivalence"] = {
        "pass": bool(e["identical"]),
        "detail": f"{e['rows']:,} rows, digest {e['digest']}",
    }
    x = log["crosscheck"]
    ok = x["sampled"] > 0 and x["confirmed"] / x["sampled"] >= MIN_CONFIRMED_SHARE
    g["crosscheck"] = {
        "pass": ok,
        "detail": f"{x['confirmed']} of {x['sampled']} confirmed",
    }
    r = log["restatement_recall"]
    ok = r["detectable"] > 0 and r["caught"] / r["detectable"] >= MIN_RECALL_SHARE
    g["restatement_recall"] = {
        "pass": ok,
        "detail": f"{r['caught']} of {r['detectable']} Item 4.02 companies flagged"
        + (
            ""
            if r.get("source", "sec_full_text_search") == "sec_full_text_search"
            else f" ({r['source']})"
        ),
    }
    a = log["api"]
    c = a.get("counts", {})
    g["api_contract"] = {
        "pass": bool(a["pass"]),
        "detail": f"{c.get('parquet_rows', 0):,} changes, {c.get('company_files', 0):,} company files, "
        f"{c.get('sampled_companies', 0)} re-derived"
        + (
            ""
            if a["pass"]
            else f"; {len(a.get('problems', []))} problems: {'; '.join(a.get('problems', [])[:3])}"
        ),
    }
    return g


def _paths() -> tuple[Path, Path, dict[str, str]]:
    data = Path(os.environ.get("RADAR_DATA", ROOT / "data")).resolve()
    db = Path(
        os.environ.get("RADAR_DB", ROOT / "dbt" / "target" / "radar.duckdb")
    ).resolve()
    return data, db, {"RADAR_DATA": str(data), "RADAR_DB": str(db)}


# Each step takes (data, db, env, outputs of the earlier steps) and returns something JSON can hold.
# `python -m radar.refresh` runs them in order in one process; the Airflow DAG in orchestration/dags runs
# each one as its own task (`python -m radar.refresh step NAME`) and passes outputs through RADAR_STATE.


def _discover(data, db, env, done):
    from radar import quarters

    return quarters.available()


def _ingest(data, db, env, done):
    return run(
        [sys.executable, "-m", "radar.ingest", "--data", str(data), *done["discover"]],
        env=env,
    )


def _notices(data, db, env, done):
    return run(
        [sys.executable, "-m", "radar.restatements", "fetch", str(data)], env=env
    )


def _dbt_build(data, db, env, done):
    return run(["dbt", "build", "--profiles-dir", "."], cwd=ROOT / "dbt", env=env)


def _equivalence(data, db, env, done):
    return run([sys.executable, "-m", "radar.equivalence", str(data)], env=env)


def _crosscheck(data, db, env, done):
    return run([sys.executable, "-m", "radar.verify_edgar", str(db)], env=env)


def _recall(data, db, env, done):
    return run(
        [
            sys.executable,
            "-m",
            "radar.restatements",
            "measure",
            str(db),
            str(OUT / "restatement_recall.json"),
        ],
        env=env,
    )


def _export(data, db, env, done):
    return run(
        [
            sys.executable,
            "-m",
            "radar.export",
            str(db),
            str(OUT),
            str(data / "manifest.json"),
        ],
        env=env,
    )


def _publish(data, db, env, done):
    from radar import publish

    # docs/: the API goes to docs/api/v1, the feeds to docs/feeds
    return publish.build(str(db), str(OUT.parent), str(data))


def _api_contract(data, db, env, done):
    from radar import publish

    return publish.check(str(db), str(OUT.parent))


STEPS = {
    "discover": _discover,
    "ingest": _ingest,
    "notices": _notices,
    "dbt_build": _dbt_build,
    "equivalence": _equivalence,
    "crosscheck": _crosscheck,
    "recall": _recall,
    "export": _export,
    "publish": _publish,
    "api_contract": _api_contract,
}


def run_step(name: str, done: dict, seconds: dict) -> object:
    data, db, env = _paths()
    t = time.monotonic()
    out = STEPS[name](data, db, env, done)
    seconds[name] = round(time.monotonic() - t, 1)
    done[name] = out
    print(f"{name}: {seconds[name]}s", flush=True)
    return out


def finalize(done: dict, seconds: dict, total_seconds: float) -> int:
    """Assemble the run log from the step outputs, apply the gates, write run.json (and runs.json on a pass)."""
    data = _paths()[0]
    qs, notices, dbt_log, proof = (
        done["discover"],
        done["notices"],
        done["dbt_build"],
        done["equivalence"],
    )
    published, api_check = done["publish"], done["api_contract"]

    manifest = json.loads((data / "manifest.json").read_text())
    summary = json.loads((OUT / "summary.json").read_text())
    xc = json.loads((OUT / "edgar_crosscheck.json").read_text())
    eq = json.loads(proof[proof.index("{") :])
    recall = json.loads((OUT / "restatement_recall.json").read_text())["summary"]
    notice_info = (
        json.loads(notices.strip().splitlines()[-1]) if notices.strip() else {}
    )
    (OUT / "incremental_equivalence.json").write_text(json.dumps(eq, indent=2) + "\n")
    m = re.search(r"PASS=(\d+) WARN=(\d+) ERROR=(\d+)", dbt_log)
    runs_path = OUT / "runs.json"
    runs = json.loads(runs_path.read_text()) if runs_path.exists() else []

    server, repo, run_id = (
        os.environ.get(k, "")
        for k in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID")
    )
    log = {
        "run_at": now_utc(),
        "trigger": os.environ.get("GITHUB_EVENT_NAME", "local"),
        "orchestrator": os.environ.get("RADAR_ORCHESTRATOR", "script"),
        "run_url": f"{server}/{repo}/actions/runs/{run_id}" if run_id else None,
        "commit": os.environ.get("GITHUB_SHA", "")[:7] or None,
        "quarters": qs,
        "quarter_rows": {q: manifest[q]["num"]["source_lines"] for q in qs},
        "source_rows": summary["source_rows"],
        "quarantined_rows": summary["quarantined_rows"],
        "material_changes": summary["material_changes"],
        "companies_with_material_change": summary["companies_with_material_change"],
        "dbt": {
            "pass": int(m.group(1)),
            "warn": int(m.group(2)),
            "error": int(m.group(3)),
        }
        if m
        else {"pass": 0, "warn": 0, "error": 1},
        "equivalence": {
            "rows": eq["full_refresh"]["rows"],
            "digest": eq["full_refresh"]["digest"],
            "identical": eq["identical"],
        },
        "crosscheck": {
            "sampled": xc["sampled"],
            "confirmed": xc["confirmed_by_companyfacts_api"],
        },
        "restatement_recall": {
            "detectable": recall["detectable"],
            "caught": recall["caught"],
            "recall_pct": recall["recall_pct"],
            "amendment_recall_pct": recall["amendment_recall_pct"],
            "source": notice_info.get("source", "unknown"),
        },
        "api": {
            "pass": api_check["pass"],
            "counts": api_check["counts"],
            "problems": api_check["problems"][:20],
            "new_since_previous": published["new_since_previous"],
            "withdrawn_since_previous": published["withdrawn_since_previous"],
            "label_source": published["label_source"],
        },
        "step_seconds": {k: seconds[k] for k in STEPS if k in seconds},
    }
    log["gates"] = gates(log, runs[-1] if runs else None)
    log["status"] = "pass" if all(v["pass"] for v in log["gates"].values()) else "fail"
    log["total_seconds"] = round(total_seconds, 1)

    (OUT / "run.json").write_text(json.dumps(log, indent=2) + "\n")
    if log["status"] == "pass":
        runs_path.write_text(json.dumps((runs + [log])[-KEEP_RUNS:], indent=2) + "\n")
    for name, g in log["gates"].items():
        print(f"{'PASS' if g['pass'] else 'FAIL'} {name}: {g['detail']}")
    print(f"status={log['status']} total={log['total_seconds']}s")
    return 0 if log["status"] == "pass" else 1


def main() -> int:
    started = time.monotonic()
    done: dict = {}
    seconds: dict[str, float] = {}
    for name in STEPS:
        run_step(name, done, seconds)
    return finalize(done, seconds, time.monotonic() - started)


# What each step reads from earlier steps (files on disk or returned outputs). The Airflow DAG must
# have exactly these upstream tasks; orchestration/tests checks it, and STEPS above is one valid order.
NEEDS = {
    "discover": [],
    "ingest": ["discover"],
    "notices": [],
    "dbt_build": ["ingest", "notices"],
    "equivalence": ["dbt_build"],
    "crosscheck": ["dbt_build"],
    "recall": ["dbt_build"],
    "export": ["equivalence", "crosscheck", "recall"],
    "publish": ["export"],
    "api_contract": ["publish"],
}


def _state_dir() -> Path:
    state = os.environ.get("RADAR_STATE")
    if not state:
        raise SystemExit("set RADAR_STATE to a folder for this run's step outputs")
    path = Path(state)
    path.mkdir(parents=True, exist_ok=True)
    return path


def _load_state(state: Path) -> tuple[dict, dict, list[float]]:
    done, seconds, starts = {}, {}, []
    for name in STEPS:
        f = state / f"{name}.json"
        if f.exists():
            saved = json.loads(f.read_text())
            done[name], seconds[name] = saved["output"], saved["seconds"]
            starts.append(saved["started"])
    return done, seconds, starts


def cli(argv: list[str]) -> int:
    """`refresh` runs everything in one process; `refresh step NAME` and `refresh finalize` are DAG tasks.

    A DAG run gives each run its own RADAR_STATE folder, so parallel tasks never share or clear state.
    """
    if not argv:
        return main()
    if argv[0] == "steps":
        print(" ".join(STEPS))
        return 0
    state = _state_dir()
    done, seconds, starts = _load_state(state)
    if argv[0] == "step" and len(argv) == 2 and argv[1] in STEPS:
        name = argv[1]
        missing = [n for n in NEEDS[name] if n not in done]
        if missing:
            raise SystemExit(f"{name} needs {missing} to finish first")
        started = time.time()
        out = run_step(name, done, seconds)
        (state / f"{name}.json").write_text(
            json.dumps({"started": started, "seconds": seconds[name], "output": out})
            + "\n"
        )
        return 0
    if argv[0] == "finalize":
        missing = [n for n in STEPS if n not in done]
        if missing:
            raise SystemExit(f"cannot finalize, steps not run: {missing}")
        return finalize(done, seconds, time.time() - min(starts))
    raise SystemExit("usage: python -m radar.refresh [steps | step NAME | finalize]")


if __name__ == "__main__":
    raise SystemExit(cli(sys.argv[1:]))
