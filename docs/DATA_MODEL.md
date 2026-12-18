# Data model

**One question drives the model: when a company reports the same number again, did it change?** Everything below exists to make "the same number" precise, keep every version of it, and rebuild only what a new quarter touches.

Figures are from the scheduled run on 15 Dec 2026 ([run.json](data/run.json)): 25,826,602 source rows, 7,421,308 fact versions, 56,822 changes of 0.5% or more.

```mermaid
erDiagram
  stg_sec__submissions ||--o{ stg_sec__numbers : "adsh"
  stg_sec__submissions ||--o{ int_comparable_facts : "adsh"
  int_comparable_facts ||--|| fct_fact_versions : "fact_key + adsh"
  fct_fact_versions ||--o| fct_reported_changes : "fact_key + version_no"
  dim_companies ||--o{ fct_fact_versions : "cik"
  dim_companies ||--|| mart_company_changes : "cik"
  headline_concepts ||--|| mart_concept_change_rates : "tag"
```

## The key idea: a fact key

A **fact** is one company, one concept, one period end and one duration: `md5(cik | tag | period_end | duration_quarters)`. Net income for DuPont for the 12 months ending 31 Dec 2024 is one fact. Every filing that reports it adds a **version** of that fact.

Comparing versions only makes sense if the fact means the same thing each time, so staging keeps company-level US-dollar values on the standard `us-gaap` and `srt` taxonomies and drops segment breakdowns, co-registrant values and company extension tags ([stg_sec__numbers.sql](../dbt/models/staging/stg_sec__numbers.sql)). That loses detail on purpose.

## Tables

| Model | Grain: one row per | Key (tested) | Materialized |
|---|---|---|---|
| `stg_sec__submissions` | 10-K, 10-K/A, 10-Q or 10-Q/A filing | `adsh` unique, not null | view |
| `stg_sec__numbers` | value in a filing | `adsh, tag, period_end, duration_quarters` unique | view |
| `int_comparable_facts` | fact reported in a filing | `adsh, fact_key` unique; `adsh` must exist in submissions | table |
| `fct_fact_versions` | version of a fact, in filing order | `fact_key, version_no` unique | **incremental**, delete+insert on `fact_key` |
| `fct_reported_changes` | version whose value differs from the one before | inherits `fact_key, version_no`; `change_type` in an accepted list | table |
| `dim_companies` | company (CIK), latest name in the window | `cik` unique, not null | table |
| `mart_company_changes` | company | `cik` | table |
| `mart_concept_change_rates` | headline concept from the seed | `tag` unique, not null | table |

Keys and tests: [schema.yml](../dbt/models/schema.yml). Four singular tests check what column tests cannot ([dbt/tests](../dbt/tests/)):

- versions reconcile 1:1 with `int_comparable_facts`, so an incremental run cannot lose or duplicate a fact;
- each fact's versions are numbered 1 to n with no gaps;
- a later version is never filed before the one it replaced;
- every change row matches an independent recomputation from the versions table.

## How history is kept

`fct_fact_versions` is the history. It is append-shaped but not append-only: a 10-K/A filed in 2026 can add a version to a 2023 fact, and that changes the version numbers and "previous value" of everything after it.

So the incremental strategy is **delete+insert on `fact_key`** ([fct_fact_versions.sql](../dbt/models/marts/fct_fact_versions.sql)):

1. Find every `fact_key` that appears in a quarter newer than the latest one already loaded.
2. Delete all versions of those facts.
3. Rebuild them from every filing, so `row_number()` and `lag()` see the whole history.

Facts no new filing touches are left alone. The risk with this design is a quiet ordering bug, so `make prove` builds six quarters, adds the seventh incrementally, rebuilds all seven from scratch, and compares the two: **7,421,308 rows and the same md5 digest both ways** ([incremental_equivalence.json](data/incremental_equivalence.json)). The weekly run repeats this as a publish gate.

Change types come from simple, ordered rules in [fct_reported_changes.sql](../dbt/models/marts/fct_reported_changes.sql): `sign_flip`, `scale_error` (an exact factor of 1,000 or 1,000,000), `minor` (under the `materiality_threshold` of 0.005), `amendment`, else `recast_in_later_report`.

## Consumers

| Consumer | Reads | Used for |
|---|---|---|
| [Explorer](https://vasilendata.github.io/restatement-radar/) | JSON from `radar/export.py` | browse changes by concept and company |
| `python -m radar.company <cik>` | exported JSON | one company's changes from the command line |
| `radar/verify_edgar.py` | `fct_reported_changes` | sample 100 changes and confirm them with the SEC API (92 of 100 on 15 Dec) |
| Weekly refresh gates | all marts | publish only if quarantine, dbt, volume, equivalence and cross-check pass |
| [Snowflake run](../snowflake/README.md) | the same dbt models (`--target snowflake`) | built once on a free trial from the raw rows; 16 of 16 checks match DuckDB, incremental == full rebuild |
| [BigQuery port](../bigquery/README.md) | same models in GoogleSQL | re-run once in the free sandbox; 15 of 15 checks match DuckDB |

## Limits

- Seven quarters (2025 Q1 to 2026 Q3). A value first reported before 2025 Q1 starts at version 1 inside this window.
- Standard tags only. A company that moves a figure to its own extension tag drops out of the comparison.
- `dim_companies` keeps the latest name only; name history is not tracked.
- The 0.5% threshold is a choice, set in `dbt_project.yml`.
