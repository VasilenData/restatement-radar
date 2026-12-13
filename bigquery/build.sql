-- Restatement Radar on BigQuery: the dbt model chain ported to GoogleSQL.
-- Dataset `radar` (EU). Two inputs are loaded from local Parquet first (see README.md):
--   radar.raw_submissions  SEC sub.txt columns for 7 quarters, raw strings
--   radar.staged_numbers   output of the stg_sec__numbers view, exported from DuckDB
-- Views where the dbt project uses views, plus int and versions as views to stay
-- inside the sandbox's 10 GiB lifetime storage. Small outputs are tables.
-- The 0.005 materiality threshold matches dbt_project.yml.

CREATE OR REPLACE VIEW radar.stg_sec__submissions AS
SELECT
  adsh,
  CAST(cik AS INT64) AS cik,
  name AS company_name,
  form,
  form LIKE '%/A' AS is_amendment,
  PARSE_DATE('%Y%m%d', filed) AS filed_date,
  SAFE_CAST(accepted AS TIMESTAMP) AS accepted_at,
  SAFE.PARSE_DATE('%Y%m%d', period) AS period_end,
  SAFE_CAST(fy AS INT64) AS fiscal_year,
  fp AS fiscal_period,
  prevrpt = '1' AS was_later_amended,
  quarter AS source_quarter
FROM radar.raw_submissions
WHERE form IN ('10-K', '10-K/A', '10-Q', '10-Q/A');

CREATE OR REPLACE TABLE radar.headline_concepts AS
SELECT * FROM UNNEST([
  STRUCT('Revenues' AS tag, 'Revenue (Revenues)' AS label, 'income' AS statement),
  ('RevenueFromContractWithCustomerExcludingAssessedTax', 'Revenue from contracts with customers', 'income'),
  ('OperatingIncomeLoss', 'Operating income', 'income'),
  ('NetIncomeLoss', 'Net income', 'income'),
  ('NetCashProvidedByUsedInOperatingActivities', 'Operating cash flow', 'cash_flow'),
  ('CashAndCashEquivalentsAtCarryingValue', 'Cash and equivalents', 'balance'),
  ('Assets', 'Total assets', 'balance'),
  ('StockholdersEquity', "Shareholders' equity", 'balance')
]);

-- Same key text as DuckDB's md5(concat_ws('|', cik, tag, period_end, duration_quarters)).
CREATE OR REPLACE VIEW radar.int_comparable_facts AS
SELECT
  TO_HEX(MD5(CONCAT(CAST(s.cik AS STRING), '|', n.tag, '|',
                    CAST(n.period_end AS STRING), '|', CAST(n.duration_quarters AS STRING)))) AS fact_key,
  s.cik,
  n.tag,
  n.period_end,
  n.duration_quarters,
  n.amount,
  s.adsh,
  s.form,
  s.is_amendment,
  s.filed_date,
  s.accepted_at,
  s.source_quarter
FROM radar.staged_numbers AS n
JOIN radar.stg_sec__submissions AS s ON n.adsh = s.adsh;

-- Full rebuild here; the DuckDB project builds this incrementally.
-- NULLS LAST matches DuckDB's default ordering (no nulls exist in this window).
CREATE OR REPLACE VIEW radar.fct_fact_versions AS
SELECT
  fact_key, cik, tag, period_end, duration_quarters, adsh, form, is_amendment,
  filed_date, accepted_at, source_quarter, amount,
  ROW_NUMBER() OVER w AS version_no,
  LAG(amount) OVER w AS previous_amount,
  LAG(adsh) OVER w AS previous_adsh,
  LAG(form) OVER w AS previous_form,
  LAG(filed_date) OVER w AS previous_filed_date
FROM radar.int_comparable_facts
WINDOW w AS (PARTITION BY fact_key ORDER BY filed_date ASC NULLS LAST, accepted_at ASC NULLS LAST, adsh ASC NULLS LAST);

CREATE OR REPLACE TABLE radar.fct_reported_changes AS
WITH diffs AS (
  SELECT
    *,
    amount - previous_amount AS change_amount,
    CASE WHEN previous_amount <> 0
         THEN (amount - previous_amount) / ABS(previous_amount) END AS change_pct,
    CASE WHEN previous_amount <> 0 AND amount <> 0
         THEN LOG10(ABS(amount / previous_amount)) END AS log_ratio
  FROM radar.fct_fact_versions
  WHERE version_no > 1 AND amount <> previous_amount
)
SELECT
  *,
  CASE
    WHEN amount = -previous_amount THEN 'sign_flip'
    WHEN log_ratio IS NOT NULL AND ROUND(log_ratio) IN (-6, -3, 3, 6)
         AND ABS(log_ratio - ROUND(log_ratio)) < 0.0005 THEN 'scale_error'
    WHEN ABS(change_pct) < 0.005 THEN 'minor'
    WHEN is_amendment THEN 'amendment'
    ELSE 'recast_in_later_report'
  END AS change_type,
  COALESCE(ABS(change_pct) >= 0.005, TRUE) AS is_material
FROM diffs;

-- DuckDB's median() is an interpolated median that skips nulls; PERCENTILE_CONT matches.
CREATE OR REPLACE TABLE radar.mart_concept_change_rates AS
WITH rereported AS (
  SELECT tag, COUNT(*) AS values_rereported
  FROM radar.fct_fact_versions
  WHERE version_no > 1
  GROUP BY tag
),
material AS (
  SELECT
    tag,
    change_type,
    PERCENTILE_CONT(ABS(change_pct), 0.5) OVER (PARTITION BY tag) AS median_abs_change_pct
  FROM radar.fct_reported_changes
  WHERE is_material
),
changed AS (
  SELECT
    tag,
    COUNT(*) AS values_changed,
    ANY_VALUE(median_abs_change_pct) AS median_abs_change_pct,
    COUNTIF(change_type = 'amendment') AS via_amendment,
    COUNTIF(change_type = 'scale_error') AS scale_errors,
    COUNTIF(change_type = 'sign_flip') AS sign_flips
  FROM material
  GROUP BY tag
)
SELECT
  c.tag,
  c.label,
  c.statement,
  COALESCE(r.values_rereported, 0) AS values_rereported,
  COALESCE(x.values_changed, 0) AS values_changed,
  ROUND(100.0 * COALESCE(x.values_changed, 0) / NULLIF(r.values_rereported, 0), 2) AS pct_changed,
  x.median_abs_change_pct,
  COALESCE(x.via_amendment, 0) AS via_amendment,
  COALESCE(x.scale_errors, 0) AS scale_errors,
  COALESCE(x.sign_flips, 0) AS sign_flips
FROM radar.headline_concepts AS c
LEFT JOIN rereported AS r USING (tag)
LEFT JOIN changed AS x USING (tag);

CREATE OR REPLACE TABLE radar.dim_companies AS
SELECT cik, company_name, filed_date AS last_filed_date, filings
FROM (
  SELECT
    cik, company_name, filed_date,
    COUNT(*) OVER (PARTITION BY cik) AS filings,
    ROW_NUMBER() OVER (PARTITION BY cik ORDER BY filed_date DESC, accepted_at DESC, adsh DESC) AS rn
  FROM radar.stg_sec__submissions
)
WHERE rn = 1;

CREATE OR REPLACE TABLE radar.mart_company_changes AS
SELECT
  d.cik,
  d.company_name,
  COUNTIF(v.version_no > 1) AS values_rereported,
  COUNTIF(c.is_material) AS material_changes,
  COUNTIF(c.change_type = 'amendment') AS amendment_changes,
  COUNTIF(c.change_type = 'scale_error') AS scale_errors,
  COUNTIF(c.change_type = 'sign_flip') AS sign_flips
FROM radar.dim_companies AS d
JOIN radar.fct_fact_versions AS v ON v.cik = d.cik
LEFT JOIN radar.fct_reported_changes AS c
  ON c.fact_key = v.fact_key AND c.version_no = v.version_no
GROUP BY d.cik, d.company_name;
