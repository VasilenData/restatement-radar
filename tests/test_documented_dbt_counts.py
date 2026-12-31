"""The dbt test counts quoted in README.md must match the dbt project.

README says "N data tests and M unit tests". Count them from the files dbt reads
(singular tests in dbt/tests, generic tests in the model and source YAML, unit
tests in unit_tests.yml) so the sentence cannot drift when a test is added.
"""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MODELS = ROOT / "dbt" / "models"


def _tests_of(node: dict) -> int:
    return len(node.get("data_tests") or []) + len(node.get("tests") or [])


def _count_generic(doc: dict) -> int:
    total = 0
    for section in ("models", "seeds", "snapshots"):
        for item in doc.get(section) or []:
            total += _tests_of(item)
            for column in item.get("columns") or []:
                total += _tests_of(column)
    for source in doc.get("sources") or []:
        total += _tests_of(source)
        for table in source.get("tables") or []:
            total += _tests_of(table)
            for column in table.get("columns") or []:
                total += _tests_of(column)
    return total


def dbt_counts() -> tuple[int, int]:
    singular = len(list((ROOT / "dbt" / "tests").glob("*.sql")))
    generic = 0
    unit = 0
    for path in MODELS.rglob("*.yml"):
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        generic += _count_generic(doc)
        unit += len(doc.get("unit_tests") or [])
    return singular + generic, unit


def documented_counts() -> tuple[int, int]:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    match = re.search(r"(\d+) data tests and (\d+) unit tests", readme)
    assert match, "README.md no longer says 'N data tests and M unit tests'"
    return int(match.group(1)), int(match.group(2))


def test_readme_dbt_test_counts_match_the_project():
    assert documented_counts() == dbt_counts()


def test_counter_sees_singular_generic_and_unit_tests():
    data, unit = dbt_counts()
    assert len(list((ROOT / "dbt" / "tests").glob("*.sql"))) > 0
    assert data > len(list((ROOT / "dbt" / "tests").glob("*.sql")))
    assert unit > 0


def test_count_generic_handles_both_keys_and_sources():
    doc = {
        "models": [
            {
                "name": "m",
                "data_tests": ["a"],
                "columns": [{"name": "c", "tests": ["unique", "not_null"]}],
            }
        ],
        "sources": [
            {
                "name": "s",
                "tables": [
                    {
                        "name": "t",
                        "columns": [{"name": "x", "data_tests": ["not_null"]}],
                    }
                ],
            }
        ],
    }
    assert _count_generic(doc) == 4
