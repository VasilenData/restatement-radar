"""Find which SEC Financial Statement Data Set quarters are published, from the first quarter in scope to today.

The SEC publishes each quarter's file a few days after the quarter ends, so the newest quarter can be missing.
Only the tail can be missing: a gap in the middle means the source changed and the run should stop.
"""

from __future__ import annotations

import datetime as dt
import sys
import urllib.error
import urllib.request

from radar.ingest import BASE_URL, USER_AGENT

FIRST = "2025q1"


def quarter_range(first: str, today: dt.date) -> list[str]:
    year, q = int(first[:4]), int(first[5])
    out = []
    while (year, q) <= (today.year, (today.month - 1) // 3 + 1):
        out.append(f"{year}q{q}")
        year, q = (year + 1, 1) if q == 4 else (year, q + 1)
    return out


def published(url: str) -> bool:
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status == 200
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise


def available(
    first: str = FIRST, today: dt.date | None = None, exists=published
) -> list[str]:
    candidates = quarter_range(first, today or dt.date.today())
    found = [q for q in candidates if exists(BASE_URL.format(q=q))]
    if found != candidates[: len(found)]:
        raise RuntimeError(
            f"SEC quarters have a gap: published {found} of {candidates}"
        )
    return found


if __name__ == "__main__":
    print(" ".join(available(*sys.argv[1:2])))
