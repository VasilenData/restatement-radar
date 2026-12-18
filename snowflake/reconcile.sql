-- One-row reconciliation on Snowflake: the same keys and fingerprints as
-- bigquery/reconcile.sql and bigquery/reconcile_duckdb.py, in Snowflake SQL.
-- Equal fingerprints mean the two warehouses hold the same rows, not only the same counts.
-- Versions are hashed in 256 buckets (first two hex chars of fact_key) to keep
-- each aggregated string small, then the bucket hashes are hashed together.
WITH
v AS (
  SELECT
    SUBSTR(fact_key, 1, 2) AS b,
    fact_key || '|' || version_no::VARCHAR || '|' || adsh || '|' || IFNULL(previous_adsh, '-') AS k,
    version_no
  FROM analytics.fct_fact_versions
),
vb AS (
  SELECT b, MD5(LISTAGG(k, ',') WITHIN GROUP (ORDER BY k)) AS h, COUNT(*) AS n, COUNT_IF(version_no > 1) AS rereported
  FROM v
  GROUP BY b
),
ch AS (
  SELECT fact_key || '|' || version_no::VARCHAR || '|' || change_type || '|' || is_material::VARCHAR AS k
  FROM analytics.fct_reported_changes
),
co AS (
  SELECT tag || '|' || values_rereported::VARCHAR || '|' || values_changed::VARCHAR || '|'
         || ROUND(pct_changed * 100)::BIGINT::VARCHAR || '|'
         || ROUND(median_abs_change_pct * 1000000)::BIGINT::VARCHAR || '|'
         || via_amendment::VARCHAR || '|' || scale_errors::VARCHAR || '|' || sign_flips::VARCHAR AS k
  FROM analytics.mart_concept_change_rates
),
cm AS (
  SELECT cik::VARCHAR || '|' || values_rereported::VARCHAR || '|' || material_changes::VARCHAR || '|'
         || amendment_changes::VARCHAR || '|' || scale_errors::VARCHAR || '|' || sign_flips::VARCHAR AS k
  FROM analytics.mart_company_changes
),
dc AS (
  SELECT cik::VARCHAR || '|' || company_name || '|' || TO_VARCHAR(last_filed_date, 'YYYY-MM-DD') || '|' || filings::VARCHAR AS k
  FROM analytics.dim_companies
)
SELECT
  (SELECT COUNT(*) FROM sec.submissions) AS raw_submission_rows,
  (SELECT COUNT(*) FROM sec.numbers) AS raw_number_rows,
  (SELECT COUNT(*) FROM analytics.stg_sec__numbers) AS staged_number_rows,
  (SELECT COUNT(*) FROM analytics.stg_sec__submissions) AS filings_in_scope,
  (SELECT COUNT(*) FROM analytics.dim_companies) AS companies,
  (SELECT SUM(n) FROM vb) AS comparable_facts,
  (SELECT SUM(rereported) FROM vb) AS values_rereported,
  (SELECT COUNT(*) FROM analytics.fct_reported_changes) AS values_changed,
  (SELECT COUNT_IF(is_material) FROM analytics.fct_reported_changes) AS material_changes,
  (SELECT COUNT(DISTINCT cik) FROM analytics.fct_reported_changes WHERE is_material) AS companies_with_material_change,
  (SELECT LISTAGG(change_type || '=' || n::VARCHAR, ',') WITHIN GROUP (ORDER BY change_type)
     FROM (SELECT change_type, COUNT(*) AS n FROM analytics.fct_reported_changes GROUP BY change_type)) AS change_types,
  (SELECT MD5(LISTAGG(b || ':' || h, ',') WITHIN GROUP (ORDER BY b)) FROM vb) AS versions_fingerprint,
  (SELECT MD5(LISTAGG(k, ',') WITHIN GROUP (ORDER BY k)) FROM ch) AS changes_fingerprint,
  (SELECT MD5(LISTAGG(k, ',') WITHIN GROUP (ORDER BY k)) FROM co) AS concept_mart_fingerprint,
  (SELECT MD5(LISTAGG(k, ',') WITHIN GROUP (ORDER BY k)) FROM cm) AS company_mart_fingerprint,
  (SELECT MD5(LISTAGG(k, ',') WITHIN GROUP (ORDER BY k)) FROM dc) AS companies_fingerprint;
