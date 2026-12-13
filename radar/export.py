"""Export findings from the warehouse to small JSON files for the README and the public explorer."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb


def main(
    db: str = "dbt/target/radar.duckdb",
    out: str = "docs/data",
    manifest: str = "data/manifest.json",
) -> int:
    con = duckdb.connect(db, read_only=True)
    o = Path(out)
    o.mkdir(parents=True, exist_ok=True)
    m = json.loads(Path(manifest).read_text())
    q = lambda sql: con.sql(sql).fetchall()
    one = lambda sql: con.sql(sql).fetchone()[0]
    summary = {
        "quarters": sorted(m),
        "source_rows": sum(v["num"]["source_lines"] for v in m.values()),
        "quarantined_rows": sum(v["num"]["quarantined"] for v in m.values()),
        "filings_in_scope": one("select count(*) from stg_sec__submissions"),
        "companies": one("select count(*) from dim_companies"),
        "comparable_facts": one("select count(*) from int_comparable_facts"),
        "values_rereported": one(
            "select count(*) from fct_fact_versions where version_no > 1"
        ),
        "values_changed": one("select count(*) from fct_reported_changes"),
        "material_changes": one(
            "select count(*) from fct_reported_changes where is_material"
        ),
        "companies_with_material_change": one(
            "select count(distinct cik) from fct_reported_changes where is_material"
        ),
        "change_types": dict(
            q(
                "select change_type, count(*) from fct_reported_changes group by 1 order by 2 desc"
            )
        ),
        "concepts": [
            dict(
                zip(
                    [
                        "tag",
                        "label",
                        "rereported",
                        "changed",
                        "pct_changed",
                        "median_abs_change_pct",
                        "via_amendment",
                        "scale_errors",
                        "sign_flips",
                    ],
                    r,
                )
            )
            for r in q("""select tag, label, values_rereported, values_changed, pct_changed,
                                          round(median_abs_change_pct * 100, 1), via_amendment, scale_errors, sign_flips
                                   from mart_concept_change_rates""")
        ],
    }
    (o / "summary.json").write_text(json.dumps(summary, indent=2))
    rows = q("""select c.cik, d.company_name, h.label, c.tag, strftime(c.period_end, '%Y-%m-%d'), c.duration_quarters,
                       c.previous_form, strftime(c.previous_filed_date, '%Y-%m-%d'), c.previous_adsh, c.previous_amount,
                       c.form, strftime(c.filed_date, '%Y-%m-%d'), c.adsh, c.amount,
                       round(c.change_pct * 100, 2), c.change_type
                from fct_reported_changes c
                join dim_companies d using (cik)
                join headline_concepts h using (tag)
                where c.is_material
                order by d.company_name, c.tag, c.period_end, c.duration_quarters, c.cik, c.version_no""")
    # Compact rows for the browser: EDGAR links are rebuilt client-side from cik + accession number.
    fields = [
        "cik",
        "company",
        "concept",
        "tag",
        "period_end",
        "quarters",
        "before_form",
        "before_filed",
        "before_adsh",
        "before_amount",
        "after_form",
        "after_filed",
        "after_adsh",
        "after_amount",
        "change_pct",
        "change_type",
    ]
    changes = {"fields": fields, "rows": [list(r) for r in rows]}
    (o / "headline_changes.json").write_text(json.dumps(changes, separators=(",", ":")))
    print(json.dumps({k: summary[k] for k in summary if k != "concepts"}, indent=2))
    print(f"{len(rows)} headline changes exported")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(*sys.argv[1:]))
