# Restatement Radar

![Restatement Radar: 215,590 reported figures, changed later. Public SEC data.](project-cover.svg)

[![ci](https://github.com/VasilenData/restatement-radar/actions/workflows/ci.yml/badge.svg)](https://github.com/VasilenData/restatement-radar/actions/workflows/ci.yml) [![weekly refresh](https://github.com/VasilenData/restatement-radar/actions/workflows/refresh.yml/badge.svg)](https://github.com/VasilenData/restatement-radar/actions/workflows/refresh.yml)

**Finds every number a US public company changed after it first reported it.** It compares each 10-K and 10-Q filed with the SEC from 2023 Q1 to 2026 Q3 against what the same company reported for the same period earlier.

**Explorer:** https://vasilendata.github.io/restatement-radar/ (check any company by ticker) · **SQL console:** [query every change in the browser](https://vasilendata.github.io/restatement-radar/sql/) · **Open data:** [Parquet, CSV, JSON API and alert feeds](#use-the-data) · **dbt docs:** [lineage, tests and every column](https://vasilendata.github.io/restatement-radar/lineage/), rebuilt by the weekly refresh

## Result

Across 54,002,640 source rows in 15 quarters (0 dropped), 7,729 companies re-reported 6,832,302 values. **215,590 of them moved by 0.5% or more, at 6,047 companies.**

| Headline figure | Re-reported | Changed ≥0.5% | Rate |
|---|---:|---:|---:|
| Operating income | 77,844 | 6,221 | 7.99% |
| Revenue (Revenues) | 31,693 | 1,750 | 5.52% |
| Revenue from contracts with customers | 41,803 | 2,098 | 5.02% |
| Operating cash flow | 69,705 | 3,095 | 4.44% |
| Net income | 142,908 | 5,405 | 3.78% |
| Shareholders' equity | 224,331 | 4,503 | 2.01% |
| Total assets | 86,617 | 1,456 | 1.68% |
| Cash and equivalents | 74,528 | 989 | 1.33% |

Two cases, checked on EDGAR:

- **DuPont, recast.** 2024 revenue was $12,386M in the 10-K filed Feb 2025 and $6,719M in the 10-K filed Feb 2026, after the Qnity electronics business was separated on Nov 1 2025 and moved to discontinued operations ([DuPont Q4 2025 release](https://www.sec.gov/Archives/edgar/data/1666700/000166670026000007/exhibit991enrschedules-4q25.htm)).
- **Day One Biopharmaceuticals, scale error.** Its 10-K/A filed Apr 17 2026 tagged net loss for 2022 to 2025 at 1,000x the earlier amounts, for example 2023 went from -$188.9M to -$188.9B.

## Use the data

Every material change is published as open data next to the explorer: no key, no sign-up. The files are rebuilt every Monday and published only when the run passes all 7 gates. Base URL: `https://vasilendata.github.io/restatement-radar/`

| Path | What it holds |
|---|---|
| `api/v1/changes.parquet` | all 215,590 material changes, one row each, 21 columns (8.1 MB) |
| `api/v1/changes.csv.gz` | the same rows as gzipped CSV (9.4 MB) |
| `api/v1/companies.json` | index of all 7,729 companies: CIK, name, tickers, number of changes, Item 4.02 status |
| `api/v1/companies/{cik}.json` | one company: every change with both filings and EDGAR links |
| `api/v1/latest.json` | changes first published by the latest weekly run |
| `api/v1/meta.json` | publish date, counts and the SHA-256 of each bulk file |
| `api/v1/schema/*.schema.json` | JSON Schema (draft 2020-12) for each JSON file |
| `feeds/latest.xml`, `feeds/companies/{cik}.xml` | Atom feeds, for alerts in any feed reader (the 200 most recent filings overall, the latest 20 per company) |

**SQL console.** [vasilendata.github.io/restatement-radar/sql/](https://vasilendata.github.io/restatement-radar/sql/) runs DuckDB (WebAssembly) in the browser on `changes.parquet`, the recall results and the notice list, with six example queries and CSV download. Nothing runs on a server. CI runs the page's own table definitions and every example query against the published files ([test_sql_console.py](tests/test_sql_console.py)), so a renamed column fails the build instead of the page.

```sql
-- DuckDB reads the file over HTTPS, nothing to download first
SELECT company, label, period_end, before_amount, after_amount, change_type
FROM 'https://vasilendata.github.io/restatement-radar/api/v1/changes.parquet'
WHERE change_type IN ('scale_error', 'sign_flip')
ORDER BY after_filed DESC
LIMIT 20;
```

```bash
curl -s https://vasilendata.github.io/restatement-radar/api/v1/companies/1666700.json \
  | jq '.changes[] | {label: .concept.label, period_end, before: .before.amount, after: .after.amount}'
```

- **Stable ids.** `change_id` is the first 16 hex characters of sha256(fact key | earlier accession | later accession), so a change keeps its id from week to week. `first_published` is carried over from the previous publication, so "new this week" is one filter.
- **Units.** Amounts are USD as filed. `change_pct` is the change divided by the absolute earlier value (0.05 means up 5%), null when the earlier value was 0.
- **Labels.** Each tag gets the SEC's standard label from `tag.txt` in the newest quarterly archive. That file disagrees with itself: in 2026 Q3, 434 of 4,936 standard tags have a different label under us-gaap/2026 than under 2024 and 2025, often a filer's own wording (`ShareBasedCompensation` reads "Stock issued for compensation - RSUs"). 273 of the 1,579 tags with material changes are affected, so the label most taxonomy years agree on is used.
- **Contract.** `python -m radar.publish check` validates every JSON file against its schema, matches each file to its checksum in `meta.json`, requires Parquet rows = distinct ids = CSV rows = per-company totals = index total = the dbt mart, one company file and one feed per company, and re-derives 25 seeded-random companies from the warehouse field by field. The weekly run fails its `api_contract` gate if any of that breaks, and the last good files stay up.
- **Reproducible.** Two builds of the same data on the same day give byte-identical files. A week with no new filings changes only `latest.json`, `meta.json` and `feeds/latest.xml`.

## Checked against the SEC's restatement notices

A company that tells investors its earlier financial statements "should no longer be relied upon" must file an 8-K under Item 4.02. That list is independent of the radar, so it measures recall: of the companies that formally said their numbers were wrong, how many did the radar flag?

195 companies filed their first Item 4.02 notice between 2 Jan 2025 and 30 Sep 2026. A company counts only if its notice comes at least two years (730 days, `recall_lookback_days`) after the first loaded filing, so the radar holds two years of earlier reports to compare against; with data from 2023 Q1 that is the same 195 companies as before the history was extended. 175 of them later filed a 10-K or 10-Q the radar could check (2 have no periodic report in the data, 18 have not filed one since).

| Of the 175 | Companies | Share |
|---|---:|---:|
| **Flagged:** a material change to an earlier period in a report filed after the notice | **170** | **97.1%** |
| of which in a 10-K/A or 10-Q/A | 98 | 56.0% |
| Missed | 5 | 2.9% |

- **Two more years of history.** With seven quarters (2025 Q1 to 2026 Q3) the same cohort gave 160 of 175 (91.4%), and 11 of the 15 misses restated values first filed before 2025. Loading 2023 and 2024 turned 10 of those 11 into catches, and 13 companies flagged through a later report are now also flagged through an amendment.
- **Lead time.** Median 7 days from the notice to the first flagged report (30.5 days with seven quarters).
- **Base rate.** At the same 144 notice dates, the rule also flags 63.0% of companies that filed no notice, because recasts are common (54.7% with seven quarters: a longer history gives recasts more to differ from). A material change made in an amendment stays rare there: 0.8%, against 56.0% for notice filers. That is the sharp signal.
- **Precision of that signal.** 217 companies have a material change in a 10-K/A or 10-Q/A filed in the same window (2 Jan 2025 to 30 Sep 2026); 119 of them (54.8%) filed an Item 4.02 notice.
- **Every miss has a reason**, checked against the SEC company-facts API: 1 restated a value first filed in 2022, before the loaded quarters; 1 restated values in Canadian dollars, and the radar keeps USD only; 3 show no changed value in the API either.

The weekly refresh recomputes this and refuses to publish below 80% recall.

Per-company status and the reason for each miss: [restatement_recall.json](docs/data/restatement_recall.json). Notice list: [item_402_notices.csv](docs/data/item_402_notices.csv) (336 filings by 273 companies, from EDGAR full-text search, refreshed every run).

```mermaid
flowchart LR
  A[SEC quarterly ZIPs] -->|ingest.py: sha256, header contract,<br>quote-aware parse, quarantine| B[(Parquet by quarter)]
  B --> C[stg_sec__submissions<br>stg_sec__numbers]
  C --> D[int_comparable_facts]
  D -->|incremental delete+insert| E[fct_fact_versions]
  E --> F[fct_reported_changes]
  F --> G[mart_concept_change_rates<br>mart_company_changes]
  F --> H[export.py -> docs/ explorer]
  N[SEC 8-K Item 4.02 notices] -->|restatements.py| R[mart_restatement_recall]
  F --> R
```

**Data model:** grain, keys, the fact-version history and the incremental strategy for every model are in [docs/DATA_MODEL.md](docs/DATA_MODEL.md). The same models, with their lineage graph, tests and column descriptions, are browsable as [dbt docs](https://vasilendata.github.io/restatement-radar/lineage/), regenerated against the real database on every weekly refresh.

## Run it

```bash
python -m venv .venv && . .venv/bin/activate
make install
make test     # 94 tests on a real-data fixture, no download
make all      # download 15 quarters (~1.5 GB), build, prove, export
make verify   # cross-check 100 random changes with the SEC API
make recall   # recall against the SEC's Item 4.02 restatement notices
make refresh  # the weekly run: find quarters, rebuild, prove, cross-check, recall, export, publish, gate
make dag      # the same run as the Airflow 3 DAG, one task per step (Airflow in its own venv; never pushes)
make publish  # build the open data API and feeds from the warehouse, then check the contract
python -m radar.company 1666700  # look up one company's exported changes
```

Set `SEC_USER_AGENT="Your Name you@example.com"` before `make ingest`; the SEC asks every client to identify itself.

## Proof

Every number below comes from a command in this repo.

| Check | Result | Command |
|---|---|---|
| Rows reconciled | 54,002,640 source lines = accepted + quarantined, 0 quarantined | `make ingest` (writes `data/manifest.json`) |
| Rerun on unchanged data | skipped by sha256, 0.2 s vs 27 s | `make ingest` twice |
| dbt build | 10 models, 1 seed, 34 data tests and 6 unit tests: PASS=51, about 10 s on all 54.0M rows (17-core machine) | `make build` |
| dbt unit tests | 6 unit tests on small hand-made inputs pin the rules behind every number: the 5 change types and the 0.5% line (exactly 0.5% counts as material), version order for filings made the same day, which facts an incremental run rebuilds, which SEC rows are comparable at all, and which companies enter the recall cohort (729 days of history is out, 730 is in). dbt runs them before the models they cover, so a broken rule skips everything downstream and the weekly run publishes nothing. 10 of 10 seeded rule breaks are caught, each by the test named for that rule | `make build` -> [unit_tests.yml](dbt/models/unit_tests.yml), [test_unit_tests.py](tests/test_unit_tests.py) |
| Independent oracle | material changes from dbt == same logic in plain Python `csv`, no DuckDB | `tests/test_pipeline.py` |
| Incremental == full rebuild | 16,645,833 rows, digest `5301472417a47cb4c8813d46f77943a3` both ways | `make prove` -> [incremental_equivalence.json](docs/data/incremental_equivalence.json) |
| SEC cross-check | 95 of 100 random material changes confirmed by the company-facts API; 5 not present in that API, listed | `make verify` -> [edgar_crosscheck.json](docs/data/edgar_crosscheck.json) |
| Recall vs SEC restatement notices | 170 of 175 companies with an 8-K Item 4.02 notice flagged (97.1%, up from 91.4% with seven quarters); each of the 5 misses explained; a stdlib verifier recomputes the summary from the per-company rows | `make recall` -> [restatement_recall.json](docs/data/restatement_recall.json) |
| pytest | 94 passed (dbt test counts match the README, parser edge case, header contract, quarantine, line reconciliation, idempotency, oracle, DuPont, Day One, incremental, company lookup, retry, refresh gates, quarter discovery, stable export, notice list, miss reasons, recall oracle, API contract, byte-identical rebuild, first-published carry-over, new and withdrawn changes, tamper detection, JSON Schemas, Atom feeds, label vote, dbt unit tests against 10 seeded rule breaks, recall cohort window, SQL console views and example queries) | `make test`, runs in CI |
| Open data API | 215,590 changes in Parquet, CSV and 7,729 per-company JSON files plus 7,730 Atom feeds; the contract passes with 0 problems and 25 of 25 re-derived companies identical; same-day rebuild byte-identical | `make publish` -> [meta.json](https://vasilendata.github.io/restatement-radar/api/v1/meta.json) |
| Orchestration | Since 30 Dec 2026 the weekly run is an Airflow 3.4.1 DAG ([radar_weekly.py](orchestration/dags/radar_weekly.py)): 13 tasks wired to the dependencies the pipeline declares, retries with backoff on the 4 steps that call the SEC, no retries on deterministic steps, and a `publish_site` task that pushes only after the gates task passes. Airflow runs in its own environment because its constraints pin DuckDB 2.0.1 and the project pins 1.5.6. 6 DAG tests run real Airflow in CI with a stand-in interpreter (a flaky SEC call is retried, a failed gate publishes nothing, a step that keeps failing stops everything after it); 4 of 4 seeded DAG faults are caught. First Airflow run on GitHub Actions: all 7 gates passed in 232 s, then published ([run](https://github.com/VasilenData/restatement-radar/actions/runs/52688685613)) | `make dag`, CI job `airflow` -> [test_radar_weekly.py](orchestration/tests/test_radar_weekly.py) |
| Weekly rebuild | A scheduled GitHub Actions run downloads every published quarter from the SEC, rebuilds all 54.0M rows and publishes only if 7 gates pass (quarantine, dbt, volume, incremental == full, SEC cross-check, recall of at least 80% against the Item 4.02 notices, and, since 29 Dec 2026, the open data API contract). First run (seven quarters then): 167 s, all gates passed ([run](https://github.com/VasilenData/restatement-radar/actions/runs/49110204245)). First run with all 15 quarters (2023 Q1 to 2026 Q3, 54.0M rows) on 1 Jan 2027: 401 s, all 7 gates passed ([run](https://github.com/VasilenData/restatement-radar/actions/runs/53090633554)). A failed gate keeps the last good data and opens an issue | `make refresh` -> [run.json](docs/data/run.json), [refresh.yml](.github/workflows/refresh.yml) |
| Snowflake run | The same dbt project built on a Snowflake free trial from the 25,826,602 raw rows of 2025 Q1 to 2026 Q3 (the window at the time): PASS=32 in 21 s, 16 of 16 checks match DuckDB including 5 row fingerprints. Incremental == full rebuild there too, 0 rows differ either way. €0 | [snowflake/README.md](snowflake/README.md) -> [evidence](snowflake/evidence/2026-12-18.json) |
| BigQuery port | The dbt chain re-run in the BigQuery free sandbox on the 2025 Q1 to 2026 Q3 data: 15 of 15 checks match DuckDB, including 5 row fingerprints. 2.6 GB of queries, €0 | [bigquery/README.md](bigquery/README.md) -> [evidence](bigquery/evidence/2026-12-13.json) |

## Decisions

1. **Quote-aware parsing instead of dropping bad rows.** A naive tab split rejected about 500 rows per quarter: some `segments` fields hold tabs inside quotes. The parser now reads RFC 4180 quoting with explicit column types, and a real offending line is kept as a test fixture. Rows that still break the contract go to a quarantine table with a reason, never silently away.
2. **Incremental delete+insert on a fact key instead of a nightly full rebuild.** A new quarter can add versions to old facts, so the model deletes and rebuilds every fact touched by the new filings. The trade-off is a harder correctness question, answered by `make prove`, which compares the incremental result with a clean rebuild row for row.
3. **Consolidated, USD, standard tags only.** Segment rows, co-registrants and company extension tags are excluded. That loses detail but makes "the same fact" mean the same thing across companies, which the change rates depend on.

## Limits

- A change is not an error. Recasts after spin-offs, segment changes or new accounting rules are expected. Only `scale_error` and `sign_flip` point to likely tagging mistakes, and those still need a human check.
- Fifteen quarters (2023 Q1 to 2026 Q3). A value first reported before 2023 Q1 counts from its first appearance in this window, which is why the recall cohort starts two years after the first loaded filing.
- The 0.5% threshold is a choice (`materiality_threshold` in `dbt_project.yml`). A change from a reported 0 always counts as material.
- The SEC company-facts API does not hold every value in the quarterly data sets, so 5 of 100 sampled changes could not be confirmed there.
- The Item 4.02 list comes from EDGAR full-text search with three phrasings, kept only where the filer's own Items field says 4.02. A notice that uses none of those phrases would be missing. Recall counts a company as flagged when any material change to an earlier period follows the notice, which is why the base rate is reported next to it.
- Airflow runs inside the GitHub Actions job (`airflow dags test`) with a fresh metadata database each week. There is no always-on Airflow scheduler or UI; the same DAG file would deploy to one unchanged.
- Runs on DuckDB and dbt, locally or on a GitHub-hosted runner every Monday. The same dbt project was built once on a Snowflake free trial (18 Dec 2026) and the models were ported to the BigQuery free sandbox (13 Dec 2026), both with the same result, but the weekly run stays on DuckDB. The two recall models were added later (28 Dec 2026) and run on DuckDB only. The explorer and the API are static files on GitHub Pages, so there is no server-side query endpoint: the SQL console runs DuckDB in the visitor's browser on the published files.
- Built with AI assistance. All figures come from the pipeline and the checks above.

## Layout

```
radar/ingest.py          download, contract, parse, quarantine, manifest
radar/equivalence.py     incremental vs full rebuild proof
radar/verify_edgar.py    SEC company-facts cross-check
radar/restatements.py    Item 4.02 notice list, recall, a reason for every miss, verifier
radar/refresh.py         the weekly run and its 7 publish gates; each step also runs alone for Airflow
orchestration/dags/      radar_weekly.py: the weekly run as an Airflow 3 DAG
orchestration/tests/     DAG tests on real Airflow with a stand-in interpreter
radar/export.py          JSON for the explorer
radar/publish.py         open data API (Parquet, CSV, JSON), Atom feeds, JSON Schemas and the publish contract
dbt/models/              staging -> intermediate -> marts
dbt/tests/               5 singular tests (version order, contiguity, coverage, change consistency, recall status)
dbt/macros/              portable_sql.sql: the 4 spots where DuckDB and Snowflake SQL differ
snowflake/               setup, raw load, reconcile and incremental proof for the dbt project on Snowflake
bigquery/                the models in GoogleSQL, reconcile queries and job evidence
tests/                   pytest + real-data fixture (9 companies, 7 quarters, 2.1 MB)
docs/                    explorer page and SQL console (docs/sql/, GitHub Pages); docs/api and docs/feeds are written by the weekly run
```

Data: [SEC Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets), public domain. Code: MIT.
