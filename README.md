# Restatement Radar

![Restatement Radar: 56,822 reported figures, changed later. Public SEC data.](project-cover.svg)

[![ci](https://github.com/VasilenData/restatement-radar/actions/workflows/ci.yml/badge.svg)](https://github.com/VasilenData/restatement-radar/actions/workflows/ci.yml) [![weekly refresh](https://github.com/VasilenData/restatement-radar/actions/workflows/refresh.yml/badge.svg)](https://github.com/VasilenData/restatement-radar/actions/workflows/refresh.yml)

**Finds every number a US public company changed after it first reported it.** It compares each 10-K and 10-Q filed with the SEC from 2025 Q1 to 2026 Q3 against what the same company reported for the same period earlier.

**Explorer:** https://vasilendata.github.io/restatement-radar/ · **dbt docs:** [lineage, tests and every column](https://vasilendata.github.io/restatement-radar/lineage/), rebuilt by the weekly refresh

## Result

Across 25,826,602 source rows (0 dropped), 6,375 companies re-reported 2,238,989 values. **56,822 of them moved by 0.5% or more, at 4,101 companies.**

| Headline figure | Re-reported | Changed ≥0.5% | Rate |
|---|---:|---:|---:|
| Operating income | 20,120 | 1,462 | 7.27% |
| Revenue (Revenues) | 8,351 | 455 | 5.45% |
| Revenue from contracts with customers | 11,026 | 488 | 4.43% |
| Operating cash flow | 18,958 | 692 | 3.65% |
| Net income | 43,101 | 1,307 | 3.03% |
| Shareholders' equity | 85,181 | 1,220 | 1.43% |
| Cash and equivalents | 28,443 | 346 | 1.22% |
| Total assets | 34,634 | 362 | 1.05% |

Two cases, checked on EDGAR:

- **DuPont, recast.** 2024 revenue was $12,386M in the 10-K filed Feb 2025 and $6,719M in the 10-K filed Feb 2026, after the Qnity electronics business was separated on Nov 1 2025 and moved to discontinued operations ([DuPont Q4 2025 release](https://www.sec.gov/Archives/edgar/data/1666700/000166670026000007/exhibit991enrschedules-4q25.htm)).
- **Day One Biopharmaceuticals, scale error.** Its 10-K/A filed Apr 17 2026 tagged net loss for 2022 to 2025 at 1,000x the earlier amounts, for example 2023 went from -$188.9M to -$188.9B.

```mermaid
flowchart LR
  A[SEC quarterly ZIPs] -->|ingest.py: sha256, header contract,<br>quote-aware parse, quarantine| B[(Parquet by quarter)]
  B --> C[stg_sec__submissions<br>stg_sec__numbers]
  C --> D[int_comparable_facts]
  D -->|incremental delete+insert| E[fct_fact_versions]
  E --> F[fct_reported_changes]
  F --> G[mart_concept_change_rates<br>mart_company_changes]
  F --> H[export.py -> docs/ explorer]
```

**Data model:** grain, keys, the fact-version history and the incremental strategy for every model are in [docs/DATA_MODEL.md](docs/DATA_MODEL.md). The same models, with their lineage graph, tests and column descriptions, are browsable as [dbt docs](https://vasilendata.github.io/restatement-radar/lineage/), regenerated against the real database on every weekly refresh.

## Run it

```bash
python -m venv .venv && . .venv/bin/activate
make install
make test     # 33 tests on a real-data fixture, no download
make all      # download 7 quarters (~0.6 GB), build, prove, export
make verify   # cross-check 100 random changes with the SEC API
make refresh  # the weekly run: find quarters, rebuild, prove, cross-check, gate, export
python -m radar.company 1666700  # look up one company's exported changes
```

Set `SEC_USER_AGENT="Your Name you@example.com"` before `make ingest`; the SEC asks every client to identify itself.

## Proof

Every number below comes from a command in this repo.

| Check | Result | Command |
|---|---|---|
| Rows reconciled | 25,826,602 source lines = accepted + quarantined, 0 quarantined | `make ingest` (writes `data/manifest.json`) |
| Rerun on unchanged data | skipped by sha256, 0.2 s vs 27 s | `make ingest` twice |
| dbt build | 8 models, 1 seed, 23 data tests: PASS=32, about 9 s | `make build` |
| Independent oracle | material changes from dbt == same logic in plain Python `csv`, no DuckDB | `tests/test_pipeline.py` |
| Incremental == full rebuild | 7,421,308 rows, digest `b471e1b2ec8f4dfc99644ba3c233c770` both ways | `make prove` -> [incremental_equivalence.json](docs/data/incremental_equivalence.json) |
| SEC cross-check | 92 of 100 random material changes confirmed by the company-facts API; 8 not present in that API, listed | `make verify` -> [edgar_crosscheck.json](docs/data/edgar_crosscheck.json) |
| pytest | 33 passed (parser edge case, header contract, quarantine, line reconciliation, idempotency, oracle, DuPont, Day One, incremental, company lookup, retry, refresh gates, quarter discovery, stable export) | `make test`, runs in CI |
| Weekly rebuild | A scheduled GitHub Actions run downloads every published quarter from the SEC, rebuilds all 25.8M rows and publishes only if 5 gates pass (quarantine, dbt, volume, incremental == full, SEC cross-check). First run: 167 s, all gates passed, same digest as above ([run](https://github.com/VasilenData/restatement-radar/actions/runs/49110204245)). A failed gate keeps the last good data and opens an issue | `make refresh` -> [run.json](docs/data/run.json), [refresh.yml](.github/workflows/refresh.yml) |
| Snowflake run | The same dbt project built on a Snowflake free trial from all 25,826,602 raw rows: PASS=32 in 21 s, 16 of 16 checks match DuckDB including 5 row fingerprints. Incremental == full rebuild there too, 0 rows differ either way. €0 | [snowflake/README.md](snowflake/README.md) -> [evidence](snowflake/evidence/2026-12-18.json) |
| BigQuery port | The dbt chain re-run in the BigQuery free sandbox: 15 of 15 checks match DuckDB, including 5 row fingerprints. 2.6 GB of queries, €0 | [bigquery/README.md](bigquery/README.md) -> [evidence](bigquery/evidence/2026-12-13.json) |

## Decisions

1. **Quote-aware parsing instead of dropping bad rows.** A naive tab split rejected about 500 rows per quarter: some `segments` fields hold tabs inside quotes. The parser now reads RFC 4180 quoting with explicit column types, and a real offending line is kept as a test fixture. Rows that still break the contract go to a quarantine table with a reason, never silently away.
2. **Incremental delete+insert on a fact key instead of a nightly full rebuild.** A new quarter can add versions to old facts, so the model deletes and rebuilds every fact touched by the new filings. The trade-off is a harder correctness question, answered by `make prove`, which compares the incremental result with a clean rebuild row for row.
3. **Consolidated, USD, standard tags only.** Segment rows, co-registrants and company extension tags are excluded. That loses detail but makes "the same fact" mean the same thing across companies, which the change rates depend on.

## Limits

- A change is not an error. Recasts after spin-offs, segment changes or new accounting rules are expected. Only `scale_error` and `sign_flip` point to likely tagging mistakes, and those still need a human check.
- Seven quarters only. A value first reported before 2025 Q1 counts from its first appearance in this window.
- The 0.5% threshold is a choice (`materiality_threshold` in `dbt_project.yml`). A change from a reported 0 always counts as material.
- The SEC company-facts API does not hold every value in the quarterly data sets, so 8 of 100 sampled changes could not be confirmed there.
- Runs on DuckDB and dbt, locally or on a GitHub-hosted runner every Monday. The same dbt project was built once on a Snowflake free trial (18 Dec 2026) and the models were ported to the BigQuery free sandbox (13 Dec 2026), both with the same result, but the weekly run stays on DuckDB. The explorer is a static page.
- Built with AI assistance. All figures come from the pipeline and the checks above.

## Layout

```
radar/ingest.py          download, contract, parse, quarantine, manifest
radar/equivalence.py     incremental vs full rebuild proof
radar/verify_edgar.py    SEC company-facts cross-check
radar/export.py          JSON for the explorer
dbt/models/              staging -> intermediate -> marts
dbt/tests/               4 singular tests (version order, contiguity, coverage, change consistency)
dbt/macros/              portable_sql.sql: the 4 spots where DuckDB and Snowflake SQL differ
snowflake/               setup, raw load, reconcile and incremental proof for the dbt project on Snowflake
bigquery/                the models in GoogleSQL, reconcile queries and job evidence
tests/                   pytest + real-data fixture (9 companies, 7 quarters, 2.1 MB)
docs/                    explorer page (GitHub Pages)
```

Data: [SEC Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets), public domain. Code: MIT.
