"""Build the reconcile.sql keys on the DuckDB warehouse and print them as JSON.

Usage: python bigquery/reconcile_duckdb.py --warehouse dbt/target/radar.duckdb \
           --uploads bigquery/upload
"""

import argparse
import json
from pathlib import Path

import duckdb

QUERY = """
WITH
v AS (
  SELECT substr(fact_key, 1, 2) AS b,
         fact_key || '|' || CAST(version_no AS VARCHAR) || '|' || adsh || '|' || coalesce(previous_adsh, '-') AS k,
         version_no
  FROM fct_fact_versions
),
vb AS (
  SELECT b, md5(string_agg(k, ',' ORDER BY k)) AS h, count(*) AS n,
         count(*) FILTER (WHERE version_no > 1) AS rereported
  FROM v GROUP BY b
),
ch AS (
  SELECT fact_key || '|' || CAST(version_no AS VARCHAR) || '|' || change_type || '|' || CAST(is_material AS VARCHAR) AS k
  FROM fct_reported_changes
),
co AS (
  SELECT tag || '|' || CAST(values_rereported AS VARCHAR) || '|' || CAST(values_changed AS VARCHAR) || '|'
         || CAST(CAST(round(pct_changed * 100) AS BIGINT) AS VARCHAR) || '|'
         || CAST(CAST(round(median_abs_change_pct * 1000000) AS BIGINT) AS VARCHAR) || '|'
         || CAST(via_amendment AS VARCHAR) || '|' || CAST(scale_errors AS VARCHAR) || '|' || CAST(sign_flips AS VARCHAR) AS k
  FROM mart_concept_change_rates
),
cm AS (
  SELECT CAST(cik AS VARCHAR) || '|' || CAST(values_rereported AS VARCHAR) || '|' || CAST(material_changes AS VARCHAR) || '|'
         || CAST(amendment_changes AS VARCHAR) || '|' || CAST(scale_errors AS VARCHAR) || '|' || CAST(sign_flips AS VARCHAR) AS k
  FROM mart_company_changes
),
dc AS (
  SELECT CAST(cik AS VARCHAR) || '|' || company_name || '|' || CAST(last_filed_date AS VARCHAR) || '|' || CAST(filings AS VARCHAR) AS k
  FROM dim_companies
)
SELECT
  (SELECT count(*) FROM stg_sec__submissions) AS filings_in_scope,
  (SELECT count(*) FROM dim_companies) AS companies,
  (SELECT sum(n) FROM vb) AS comparable_facts,
  (SELECT sum(rereported) FROM vb) AS values_rereported,
  (SELECT count(*) FROM fct_reported_changes) AS values_changed,
  (SELECT count(*) FILTER (WHERE is_material) FROM fct_reported_changes) AS material_changes,
  (SELECT count(DISTINCT cik) FROM fct_reported_changes WHERE is_material) AS companies_with_material_change,
  (SELECT string_agg(change_type || '=' || CAST(n AS VARCHAR), ',' ORDER BY change_type)
     FROM (SELECT change_type, count(*) AS n FROM fct_reported_changes GROUP BY change_type)) AS change_types,
  (SELECT md5(string_agg(b || ':' || h, ',' ORDER BY b)) FROM vb) AS versions_fingerprint,
  (SELECT md5(string_agg(k, ',' ORDER BY k)) FROM ch) AS changes_fingerprint,
  (SELECT md5(string_agg(k, ',' ORDER BY k)) FROM co) AS concept_mart_fingerprint,
  (SELECT md5(string_agg(k, ',' ORDER BY k)) FROM cm) AS company_mart_fingerprint,
  (SELECT md5(string_agg(k, ',' ORDER BY k)) FROM dc) AS companies_fingerprint
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", required=True)
    parser.add_argument(
        "--uploads", help="folder with the uploaded Parquet, to count its rows"
    )
    args = parser.parse_args()
    con = duckdb.connect(args.warehouse, read_only=True)
    cursor = con.execute(QUERY)
    names = [column[0] for column in cursor.description]
    result = dict(zip(names, cursor.fetchone()))
    if args.uploads:
        folder = Path(args.uploads)
        result = {
            "raw_submission_rows": con.execute(
                f"SELECT count(*) FROM read_parquet('{folder / 'raw_submissions.parquet'}')"
            ).fetchone()[0],
            "staged_number_rows": con.execute(
                f"SELECT count(*) FROM read_parquet('{folder / 'staged_numbers_*.parquet'}')"
            ).fetchone()[0],
            **result,
        }
    print(
        json.dumps(
            {
                key: int(value) if isinstance(value, int) else value
                for key, value in result.items()
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
