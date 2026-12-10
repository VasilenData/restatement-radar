"""List a company's changed figures from the published JSON export."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPORT_PATH = ROOT / "docs" / "data" / "headline_changes.json"


def normalize_cik(value: str | int) -> int:
    """Return a numeric CIK, accepting SEC-style zero padding."""
    text = str(value).strip()
    if not text.isascii() or not text.isdecimal() or int(text) <= 0:
        raise ValueError("CIK must be a positive number")
    return int(text)


def find_company_changes(
    cik: str | int, export_path: str | Path = EXPORT_PATH
) -> list[dict]:
    """Return exported change rows for one CIK without rebuilding the SEC dataset."""
    target_cik = normalize_cik(cik)
    payload = json.loads(Path(export_path).read_text(encoding="utf-8"))
    fields = payload["fields"]
    indexes = {field: index for index, field in enumerate(fields)}
    if "cik" not in indexes:
        raise ValueError("published export is missing the cik field")

    matches = []
    for values in payload["rows"]:
        row = dict(zip(fields, values, strict=True))
        if normalize_cik(row["cik"]) == target_cik:
            matches.append(row)
    return matches


def format_usd(value: float) -> str:
    """Format an exported USD amount without unnecessary trailing zeroes."""
    amount = float(value)
    formatted = f"{abs(amount):,.2f}".rstrip("0").rstrip(".")
    sign = "-" if amount < 0 else ""
    return f"{sign}${formatted}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="List changed figures for one company from the published export."
    )
    parser.add_argument(
        "cik", help="SEC Central Index Key (CIK), with or without leading zeroes"
    )
    args = parser.parse_args(argv)
    try:
        cik = normalize_cik(args.cik)
    except ValueError as exc:
        parser.error(str(exc))

    changes = find_company_changes(cik, EXPORT_PATH)
    if not changes:
        print(f"No changed figures found for CIK {cik:010d}.")
        return 0

    print(f"{changes[0]['company']} (CIK {cik:010d}): {len(changes)} changed figures")
    for row in changes:
        print(
            f"  {row['period_end']} | {row['concept']} [{row['tag']}] | "
            f"{row['before_form']} filed {row['before_filed']} "
            f"{format_usd(row['before_amount'])} -> "
            f"{row['after_form']} filed {row['after_filed']} "
            f"{format_usd(row['after_amount'])} | "
            f"{float(row['change_pct']):+.2f}% | {row['change_type']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
