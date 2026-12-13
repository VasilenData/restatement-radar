QUARTERS ?= 2025q1 2025q2 2025q3 2025q4 2026q1 2026q2 2026q3
export RADAR_DATA ?= $(CURDIR)/data
export RADAR_DB ?= $(CURDIR)/dbt/target/radar.duckdb

.PHONY: install ingest build test prove verify export refresh all clean

install:
	python -m pip install -r requirements.txt

ingest:            ## download, validate and land the SEC quarters as Parquet
	python -m radar.ingest $(QUARTERS)

build:             ## dbt models + 32 data tests
	cd dbt && dbt build --profiles-dir .

test:              ## pytest on the real-data fixture (no download needed)
	python -m pytest -q

prove:             ## incremental build == full rebuild
	python -m radar.equivalence

verify:            ## cross-check 100 random material changes with the SEC company-facts API
	python -m radar.verify_edgar

export:            ## JSON for the explorer page in docs/
	python -m radar.export

refresh:           ## the scheduled run: find quarters, rebuild, prove, cross-check, export, gate
	python -m radar.refresh

all: ingest build prove export

clean:
	rm -rf data/parquet data/manifest.json dbt/target
