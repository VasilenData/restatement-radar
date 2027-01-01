QUARTERS ?= 2023q1 2023q2 2023q3 2023q4 2024q1 2024q2 2024q3 2024q4 2025q1 2025q2 2025q3 2025q4 2026q1 2026q2 2026q3
export RADAR_DATA ?= $(CURDIR)/data
export RADAR_DB ?= $(CURDIR)/dbt/target/radar.duckdb

.PHONY: install ingest build test prove verify recall export publish refresh dag all clean

install:
	python -m pip install -r requirements.txt

ingest:            ## download, validate and land the SEC quarters as Parquet
	python -m radar.ingest $(QUARTERS)

build:             ## dbt models + 34 data tests + 6 unit tests
	cd dbt && dbt build --profiles-dir .

test:              ## pytest on the real-data fixture (no download needed)
	python -m pytest -q

prove:             ## incremental build == full rebuild
	python -m radar.equivalence

verify:            ## cross-check 100 random material changes with the SEC company-facts API
	python -m radar.verify_edgar

recall:            ## recall against the SEC's 8-K Item 4.02 restatement notices (after make build)
	python -m radar.restatements fetch
	cd dbt && dbt build --profiles-dir . --select stg_sec__item_402_notices+
	python -m radar.restatements measure
	python -m radar.restatements verify

export:            ## JSON for the explorer page in docs/
	python -m radar.export

publish:           ## open data API, Atom feeds and JSON Schemas into docs/, then the publish contract
	python -m radar.publish build
	python -m radar.publish check

refresh:           ## the scheduled run: find quarters, rebuild, prove, cross-check, recall, export, gate
	python -m radar.refresh

AIRFLOW ?= .venv-airflow/bin/airflow
dag:               ## the same run as the Airflow 3 DAG, one task per step (never pushes; see orchestration/requirements-airflow.txt)
	RADAR_PYTHON=$$(command -v python) AIRFLOW__CORE__DAGS_FOLDER=$(CURDIR)/orchestration/dags \
	AIRFLOW__CORE__LOAD_EXAMPLES=False sh -c '$(AIRFLOW) db migrate >/dev/null && $(AIRFLOW) dags test radar_weekly'

all: ingest build prove export

clean:
	rm -rf data/parquet data/manifest.json dbt/target
