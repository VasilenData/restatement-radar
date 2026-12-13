-- One-row reconciliation. reconcile_duckdb.py builds the same keys on the DuckDB
-- warehouse; matching fingerprints mean the outputs agree row for row.
-- Versions are hashed in 256 buckets (first two hex chars of fact_key) to keep
-- each aggregated string small, then the bucket hashes are hashed together.
WITH
v AS (
  SELECT
    SUBSTR(fact_key, 1, 2) AS b,
    CONCAT(fact_key, '|', CAST(version_no AS STRING), '|', adsh, '|', IFNULL(previous_adsh, '-')) AS k,
    version_no
  FROM radar.fct_fact_versions
),
vb AS (
  SELECT b, TO_HEX(MD5(STRING_AGG(k, ',' ORDER BY k))) AS h, COUNT(*) AS n, COUNTIF(version_no > 1) AS rereported
  FROM v
  GROUP BY b
),
ch AS (
  SELECT CONCAT(fact_key, '|', CAST(version_no AS STRING), '|', change_type, '|', CAST(is_material AS STRING)) AS k
  FROM radar.fct_reported_changes
),
co AS (
  SELECT CONCAT(
    tag, '|', CAST(values_rereported AS STRING), '|', CAST(values_changed AS STRING), '|',
    CAST(CAST(ROUND(pct_changed * 100) AS INT64) AS STRING), '|',
    CAST(CAST(ROUND(median_abs_change_pct * 1000000) AS INT64) AS STRING), '|',
    CAST(via_amendment AS STRING), '|', CAST(scale_errors AS STRING), '|', CAST(sign_flips AS STRING)) AS k
  FROM radar.mart_concept_change_rates
),
cm AS (
  SELECT CONCAT(
    CAST(cik AS STRING), '|', CAST(values_rereported AS STRING), '|', CAST(material_changes AS STRING), '|',
    CAST(amendment_changes AS STRING), '|', CAST(scale_errors AS STRING), '|', CAST(sign_flips AS STRING)) AS k
  FROM radar.mart_company_changes
),
dc AS (
  SELECT CONCAT(CAST(cik AS STRING), '|', company_name, '|', CAST(last_filed_date AS STRING), '|', CAST(filings AS STRING)) AS k
  FROM radar.dim_companies
)
SELECT
  (SELECT COUNT(*) FROM radar.raw_submissions) AS raw_submission_rows,
  (SELECT COUNT(*) FROM radar.staged_numbers) AS staged_number_rows,
  (SELECT COUNT(*) FROM radar.stg_sec__submissions) AS filings_in_scope,
  (SELECT COUNT(*) FROM radar.dim_companies) AS companies,
  (SELECT SUM(n) FROM vb) AS comparable_facts,
  (SELECT SUM(rereported) FROM vb) AS values_rereported,
  (SELECT COUNT(*) FROM radar.fct_reported_changes) AS values_changed,
  (SELECT COUNTIF(is_material) FROM radar.fct_reported_changes) AS material_changes,
  (SELECT COUNT(DISTINCT cik) FROM radar.fct_reported_changes WHERE is_material) AS companies_with_material_change,
  (SELECT STRING_AGG(CONCAT(change_type, '=', CAST(n AS STRING)), ',' ORDER BY change_type)
     FROM (SELECT change_type, COUNT(*) AS n FROM radar.fct_reported_changes GROUP BY change_type)) AS change_types,
  (SELECT TO_HEX(MD5(STRING_AGG(CONCAT(b, ':', h), ',' ORDER BY b))) FROM vb) AS versions_fingerprint,
  (SELECT TO_HEX(MD5(STRING_AGG(k, ',' ORDER BY k))) FROM ch) AS changes_fingerprint,
  (SELECT TO_HEX(MD5(STRING_AGG(k, ',' ORDER BY k))) FROM co) AS concept_mart_fingerprint,
  (SELECT TO_HEX(MD5(STRING_AGG(k, ',' ORDER BY k))) FROM cm) AS company_mart_fingerprint,
  (SELECT TO_HEX(MD5(STRING_AGG(k, ',' ORDER BY k))) FROM dc) AS companies_fingerprint;
