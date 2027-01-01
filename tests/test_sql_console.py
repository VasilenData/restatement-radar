"""The browser SQL console (docs/sql/index.html) must work on the files it loads.

The page runs DuckDB-WASM on the published open data. These tests run the page's own view
definitions and every example query with DuckDB in Python against the same published files,
so a renamed column or a broken example fails CI instead of failing in a visitor's browser.
"""

import html
import re
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
PAGE = (DOCS / "sql" / "index.html").read_text(encoding="utf-8")


def _files() -> dict[str, Path]:
    block = re.search(r"const FILES=\{(.*?)\};", PAGE).group(1)
    return {
        name: DOCS / path for name, path in re.findall(r"'([^']+)':'([^']+)'", block)
    }


def _views() -> list[str]:
    block = re.search(
        r'<script type="application/sql" id="views">(.*?)</script>', PAGE, re.DOTALL
    ).group(1)
    return [s.strip() for s in block.split(";") if s.strip()]


def _examples() -> list[tuple[str, str]]:
    return [
        (html.unescape(label), html.unescape(sql))
        for sql, label in re.findall(
            r'<button type="button" data-sql="(.*?)">(.*?)</button>', PAGE, re.DOTALL
        )
    ]


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect()
    files = _files()
    for stmt in _views():
        for name, path in files.items():
            stmt = stmt.replace(f"'{name}'", f"'{path.as_posix()}'")
        c.execute(stmt)
    yield c
    c.close()


def test_page_loads_the_published_files():
    files = _files()
    assert set(files) == {"changes.parquet", "recall.json", "notices.csv"}
    for path in files.values():
        assert path.is_file(), path


def test_views_match_the_published_data(con):
    n = con.execute("select count(*) from changes").fetchone()[0]
    meta = (DOCS / "api" / "v1" / "meta.json").read_text()
    assert f'"material_changes":{n},' in meta
    recall_cols = [r[0] for r in con.execute("describe recall").fetchall()]
    assert {"cik", "notice_date", "status", "days_to_flag"} <= set(recall_cols)
    assert "miss_example" not in recall_cols
    assert con.execute("select count(*) from notices").fetchone()[0] > 0


def test_schema_list_names_every_column(con):
    for table in ("changes", "recall", "notices"):
        cols = [r[0] for r in con.execute(f"describe {table}").fetchall()]
        section = re.search(rf"<h3>{table}</h3>(.*?)</ul>", PAGE, re.DOTALL).group(1)
        listed = re.findall(r"<li><code>([a-z_0-9]+)</code></li>", section)
        assert listed == cols, table


def test_default_query_is_the_first_example():
    default = html.unescape(
        re.search(r'<textarea id="sql"[^>]*>(.*?)</textarea>', PAGE, re.DOTALL).group(1)
    )
    assert default == _examples()[0][1]


@pytest.mark.parametrize("label, sql", _examples(), ids=[e[0] for e in _examples()])
def test_every_example_query_runs_and_returns_rows(con, label, sql):
    rows = con.execute(sql).fetchall()
    assert rows, f"{label} returned no rows"
