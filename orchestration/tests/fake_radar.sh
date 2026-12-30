#!/usr/bin/env bash
# Stands in for the project interpreter in DAG tests: `fake_radar.sh -m radar.refresh step NAME` (or
# `finalize`) appends the task to $FAKE_LOG instead of touching the SEC, dbt or git.
# FAKE_FLAKY=name fails that task's first attempt (to exercise retries);
# FAKE_FAIL=name fails it every time (finalize = a failed gate).
set -euo pipefail
name="${4:-$3}"
echo "$name" >> "$FAKE_LOG"
if [ "${FAKE_FLAKY:-}" = "$name" ] && [ "$(grep -cx "$name" "$FAKE_LOG")" = 1 ]; then
  echo "simulated SEC timeout in $name" >&2; exit 1
fi
if [ "${FAKE_FAIL:-}" = "$name" ]; then echo "simulated failure in $name" >&2; exit 1; fi
mkdir -p "$RADAR_STATE" && echo "$name" >> "$RADAR_STATE/tasks.txt"
