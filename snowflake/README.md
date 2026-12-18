# Restatement Radar on Snowflake

The same dbt project, not a hand port, built on a Snowflake free trial account on 18 Dec 2026, from all 25,826,602 raw SEC rows. The Snowflake build matches the DuckDB warehouse row for row, and the incremental model gives the same result as a full rebuild there too.

## Result

| Check | DuckDB | Snowflake |
|---|---:|---:|
| Raw filing rows loaded | 46,484 | 46,484 |
| Raw number rows loaded | 25,826,602 | 25,826,602 |
| Staged number rows | 8,143,786 | 8,143,786 |
| Filings in scope | 39,742 | 39,742 |
| Companies | 6,375 | 6,375 |
| Comparable facts | 7,421,308 | 7,421,308 |
| Values re-reported | 2,238,989 | 2,238,989 |
| Values changed | 75,500 | 75,500 |
| Material changes (0.5% or more) | 56,822 | 56,822 |
| Companies with a material change | 4,101 | 4,101 |
| Change types (5 counts) | same | same |
| Row fingerprints (5) | `ae5ea060…`, `ffc1c46b…`, `cbc69164…`, `e63a891b…`, `b755ff7d…` | identical |

**16 of 16 fields match** ([evidence/2026-12-18.json](evidence/2026-12-18.json)). The fingerprints are the ones defined in [../bigquery/README.md](../bigquery/README.md): an MD5 over every row of an output, sorted, so equal fingerprints mean the same rows, not only the same counts.

| Run | Result |
|---|---|
| Raw load | 7 Parquet files per table, `PUT` to an internal stage, `COPY INTO` by column name; every file's row count checked ([load_raw.py](load_raw.py)) |
| `dbt build --target snowflake` | PASS=32 (8 models, 1 seed, 23 data tests) in 21 s on an X-Small warehouse |
| Incremental == full rebuild | Built from 2025 Q1 to 2026 Q2, then 2026 Q3 added incrementally: 7,421,308 rows, 0 rows differ in either direction, same `HASH_AGG` ([evidence](evidence/incremental-2026-12-18.json), [prove_incremental.py](prove_incremental.py)) |
| Query time | 41 queries (load, build, reconcile), 54 s in total, 7.4 GB scanned (from `QUERY_HISTORY_BY_USER`) |
| Cost | €0. 0.11 credits metered when the evidence was written, from the trial's free credits; no payment method on the account. A 5-credit resource monitor suspends the warehouse if anything runs away |

For the incremental proof, the raw tables were backed up with a zero-copy clone, trimmed to the older quarters, and restored from the clone, so nothing was downloaded twice.

## What had to change

DuckDB keeps the exact SQL it always ran. Four macros in [../dbt/macros/portable_sql.sql](../dbt/macros/portable_sql.sql) give Snowflake its own spelling:

| DuckDB | Snowflake |
|---|---|
| `cast(strptime(x, '%Y%m%d') as date)` | `to_date(x, 'YYYYMMDD')` |
| `try_cast(strptime(x, '%Y%m%d') as date)` | `try_to_date(x, 'YYYYMMDD')` |
| `log10(x)` | `log(10, x)` |
| `count(c) filter (where p)` | `count_if(c is not null and (p))` |

Two edits apply to both warehouses: the named `window w` clause became an inline `over (...)` (Snowflake has no `WINDOW` clause), and `dim_companies` now says `nulls last` (DuckDB's default; Snowflake puts nulls first in a descending sort). After the change the DuckDB build still passes 32 of 32, gives the same 15 fields as before, and `make prove` still returns the same digest.

DuckDB reads the hive-partitioned Parquet in place; on Snowflake the quarter becomes a column at load time and `sec.submissions` and `sec.numbers` are ordinary tables, so `source('sec', ...)` resolves to them.

## Rerun

1. Build the DuckDB warehouse: `make all`.
2. In a Snowflake worksheet, as ACCOUNTADMIN, run [setup.sql](setup.sql) with your RSA public key. It creates a capped X-Small warehouse, the `RADAR` database and a key-pair service user.
3. Set `SNOWFLAKE_ACCOUNT` and `SNOWFLAKE_PRIVATE_KEY_PATH`, then `pip install dbt-snowflake` and:

```bash
python snowflake/load_raw.py --data data --work snowflake/upload --log snowflake/evidence/load.json
cd dbt && dbt build --profiles-dir . --target snowflake --target-path target_snowflake
python ../snowflake/reconcile_snowflake.py --warehouse target/radar.duckdb --data ../data \
  --run-results target_snowflake/run_results.json --load ../snowflake/evidence/load.json \
  --out ../snowflake/evidence/$(date +%F).json
python ../snowflake/prove_incremental.py --out ../snowflake/evidence/incremental-$(date +%F).json
```

## Limits

- A one-off run on a 30-day trial account, which expires in January 2027. The evidence files are the record. The weekly refresh still runs on DuckDB in GitHub Actions.
- Run from a Linux shell with key-pair auth, with AI assistance. Every figure above comes from the evidence files.
