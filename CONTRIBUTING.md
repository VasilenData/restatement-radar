# Contributing

Thanks for looking. This is a small project, so the process is short.

## Run and test

```bash
python -m venv .venv && . .venv/bin/activate
make install
make test     # pytest on the real-data fixture, no download needed
```

`make test` is what CI runs, on Python 3.10 and 3.12. Run it before you open a pull request.

The full pipeline downloads about 0.6 GB from the SEC:

```bash
export SEC_USER_AGENT="Your Name you@example.com"   # the SEC asks every client to identify itself
make all      # ingest, dbt build, incremental-equals-full proof, export
make verify   # cross-check 100 random changes with the SEC company-facts API
```

## Add a dbt test

dbt tests live in two places. Both run with `make build` (`cd dbt && dbt build --profiles-dir .`).

1. **Column or model checks** go in `dbt/models/schema.yml`. Use the built-in `unique`, `not_null`, `accepted_values` and `relationships`, or the repo's `unique_combination` macro (`dbt/macros/test_unique_combination.sql`) for multi-column keys.
2. **Rule checks** that need their own query go in `dbt/tests/` as a `.sql` file. The test passes when the query returns zero rows. See `dbt/tests/assert_versions_contiguous.sql` for the shape: a comment saying what must hold, then a `select` that returns the rows that break it.

If your test changes the number of dbt checks, update the count in the README (the Proof table and the `build` line in the Makefile).

## Pull requests

- Keep one change per pull request and touch only the files it needs.
- Add or update a test for behavior you change.
- Do not add numbers to the README unless a command in this repo produces them.
- Plain English, American spelling.

## Reporting problems

Use the issue templates: a bug report, or a data question (for example, "is this change an error or a recast?"). A change in a reported figure is not automatically an error; see Limits in the README.
