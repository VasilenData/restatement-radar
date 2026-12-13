# Restatement Radar on BigQuery

The dbt model chain, ported to GoogleSQL and run once in the BigQuery sandbox (free, no billing account) on 13 Dec 2026. The BigQuery outputs match the DuckDB warehouse row for row.

## Result

| Field | DuckDB | BigQuery |
|---|---:|---:|
| Filings in scope | 39,742 | 39,742 |
| Companies | 6,375 | 6,375 |
| Comparable facts | 7,421,308 | 7,421,308 |
| Values re-reported | 2,238,989 | 2,238,989 |
| Values changed | 75,500 | 75,500 |
| Material changes (0.5% or more) | 56,822 | 56,822 |
| Companies with a material change | 4,101 | 4,101 |
| Change types (5 counts) | same | same |
| Row fingerprints (5) | `ae5ea060…`, `ffc1c46b…`, `cbc69164…`, `e63a891b…`, `b755ff7d…` | identical |

**15 of 15 fields match**, including both input row counts ([evidence/2026-12-13.json](evidence/2026-12-13.json)).

Each fingerprint is an MD5 over every row of one output, sorted, built from its key columns (rates rounded to fixed decimals): fact versions (fact key, version, filing, previous filing), reported changes (fact key, version, change type, material flag), the concept mart, the company mart and the company dimension. Equal fingerprints mean the same rows, not only the same counts.

## What it used

From `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER ([job_stats.sql](job_stats.sql)):

| Job | Bytes processed | Slot time | Elapsed |
|---|---:|---:|---:|
| Load raw_submissions (Parquet, 46,484 rows) | 5.8 MB | 0.3 s | 1.7 s |
| Load staged_numbers (Parquet, 8,143,786 rows) | 688.6 MB | 14.4 s | 10.9 s |
| [build.sql](build.sql), 8 statements | 1.96 GB | 150.9 s | 45.2 s |
| [reconcile.sql](reconcile.sql) | 0.63 GB | 135.2 s | 17.9 s |

- Queries billed 2.60 GB, 0.24% of the sandbox's 1 TiB a month. Load jobs are free.
- Stored tables take 714 MB, 6.7% of the sandbox's 10 GiB lifetime storage ([storage.sql](storage.sql)).
- Cost: €0. The project has no billing account.

## How it is split

The 7 raw quarters hold 25,826,602 number rows. The console uploads one local file of up to 100 MB, and the sandbox gives 10 GiB of storage for life. So:

- **DuckDB:** `stg_sec__numbers` (company-level USD values on standard tags) runs locally. Its output, 8,143,786 rows in one 36.7 MB Parquet file, is the BigQuery input.
- **BigQuery:** everything else. Submissions are uploaded raw and staged here, then the intermediate model, the fact versions, the changes and all marts.

`int_comparable_facts` and `fct_fact_versions` are views, to save storage. The cost: each table built on them re-reads `staged_numbers`, about 0.63 GB each time. Storing `fct_fact_versions` as a table would trade storage for fewer bytes scanned; not measured here.

## Dialect changes

| DuckDB / dbt | BigQuery |
|---|---|
| `md5(concat_ws('\|', ...))` for the fact key | `TO_HEX(MD5(CONCAT(...)))` with the same key text |
| `median()` | `PERCENTILE_CONT(x, 0.5) OVER (PARTITION BY tag)` |
| `count(*) filter (where ...)` | `COUNTIF(...)` |
| Default null ordering | Explicit `NULLS LAST` in the version window |
| Seed `headline_concepts.csv` | `CREATE TABLE ... AS SELECT` from `UNNEST` (the sandbox has no DML) |
| Incremental `fct_fact_versions` | Full rebuild, as a view |

## Rerun

1. Build the DuckDB warehouse: `make all`.
2. Write the two inputs: `python bigquery/export_for_bigquery.py --warehouse dbt/target/radar.duckdb --data data --out bigquery/upload`
3. In a BigQuery sandbox project, run `CREATE SCHEMA radar OPTIONS (location = 'EU');`. Then use Create table > Upload for `raw_submissions.parquet` (table `raw_submissions`) and `staged_numbers_1.parquet` (table `staged_numbers`).
4. Run `build.sql`, then `reconcile.sql`.
5. Run `python bigquery/reconcile_duckdb.py --warehouse dbt/target/radar.duckdb --uploads bigquery/upload` and compare its JSON with the BigQuery result, field by field.

## Limits

- A one-off check that the models give the same answer on a cloud warehouse. The weekly refresh still runs on DuckDB in GitHub Actions.
- Staging of the number rows stays in DuckDB (see above).
- Sandbox tables expire after 60 days, so the dataset is gone by mid-February 2027. The evidence file is the record.
- Run by hand in the console, with AI assistance. Every figure above comes from the job metadata or the reconcile query.
