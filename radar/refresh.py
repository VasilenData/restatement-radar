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


def main() -> int:
    started = time.monotonic()
    data = Path(os.environ.get("RADAR_DATA", ROOT / "data")).resolve()
    db = Path(
        os.environ.get("RADAR_DB", ROOT / "dbt" / "target" / "radar.duckdb")
    ).resolve()
    env = {"RADAR_DATA": str(data), "RADAR_DB": str(db)}
    seconds: dict[str, float] = {}

    def step(name, fn):
        t = time.monotonic()
        out = fn()
        seconds[name] = round(time.monotonic() - t, 1)
        print(f"{name}: {seconds[name]}s", flush=True)
        return out

    from radar import quarters

    qs = step("discover", quarters.available)
    step(
        "ingest",
        lambda: run(
            [sys.executable, "-m", "radar.ingest", "--data", str(data), *qs], env=env
        ),
    )
    notices = step(
        "notices",
        lambda: run(
            [sys.executable, "-m", "radar.restatements", "fetch", str(data)], env=env
        ),
    )
    dbt_log = step(
        "dbt_build",
        lambda: run(["dbt", "build", "--profiles-dir", "."], cwd=ROOT / "dbt", env=env),
    )
    proof = step(
        "equivalence",
        lambda: run([sys.executable, "-m", "radar.equivalence", str(data)], env=env),
    )
    step(
        "crosscheck",
        lambda: run([sys.executable, "-m", "radar.verify_edgar", str(db)], env=env),
    )
    step(
        "recall",
        lambda: run(
            [
                sys.executable,
                "-m",
                "radar.restatements",
                "measure",
                str(db),
                str(OUT / "restatement_recall.json"),
            ],
            env=env,
        ),
    )
    step(
        "export",
        lambda: run(
            [
                sys.executable,
                "-m",
                "radar.export",
                str(db),
                str(OUT),
                str(data / "manifest.json"),
            ],
            env=env,
        ),
    )

    from radar import publish

    docs = OUT.parent  # docs/: the API goes to docs/api/v1, the feeds to docs/feeds
    published = step("publish", lambda: publish.build(str(db), str(docs), str(data)))
    api_check = step("api_contract", lambda: publish.check(str(db), str(docs)))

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
        "step_seconds": seconds,
    }
    log["gates"] = gates(log, runs[-1] if runs else None)
    log["status"] = "pass" if all(v["pass"] for v in log["gates"].values()) else "fail"
    log["total_seconds"] = round(time.monotonic() - started, 1)

    (OUT / "run.json").write_text(json.dumps(log, indent=2) + "\n")
    if log["status"] == "pass":
        runs_path.write_text(json.dumps((runs + [log])[-KEEP_RUNS:], indent=2) + "\n")
    for name, g in log["gates"].items():
        print(f"{'PASS' if g['pass'] else 'FAIL'} {name}: {g['detail']}")
    print(f"status={log['status']} total={log['total_seconds']}s")
    return 0 if log["status"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
