#!/usr/bin/env bash
# Commit the refreshed explorer data, open data API, feeds and lineage docs, then push (Pages redeploys).
# Run by the publish_site task of orchestration/dags/radar_weekly.py after every gate has passed.
set -euo pipefail
git config user.name "radar-refresh[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
git add docs/data docs/api docs/feeds
if [ -f docs/lineage/index.html ]; then git add docs/lineage; fi
python3 -c "import json;r=json.load(open('docs/data/run.json'));print('Scheduled refresh: {:,} material changes, {} quarters, all gates passed, API and feeds republished'.format(r['material_changes'], len(r['quarters'])))" > "${RUNNER_TEMP:-/tmp}/radar-commit-msg"
git commit -F "${RUNNER_TEMP:-/tmp}/radar-commit-msg"
for i in 1 2 3; do git pull --rebase --quiet && git push && exit 0; sleep 10; done
exit 1
