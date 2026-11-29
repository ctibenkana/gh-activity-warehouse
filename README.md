# gh-activity-warehouse

A data pipeline that loads public GitHub activity from [GH Archive](https://www.gharchive.org/) into a warehouse, one UTC hour at a time, and accounts for every record it reads.

**Status: early.** The first slice is in place: one hour can be downloaded, validated and loaded, and loading it again leaves the same rows. Modelling, scheduling, published data quality and the public dashboard are planned below and not built yet.

## What works today

```console
$ uv run ghaw ingest --hour 2026-11-25-15
hour                2026-11-25-15
file size           4.4 MB
lines read          4054
events loaded       4054
lines quarantined   0
duplicates dropped  0
reconciles          yes
```

- **Repeat-safe loads.** An hour is replaced as a whole inside one transaction: delete the hour, insert the hour, record the load. Running the same hour twice gives the same result, and a failure part-way leaves the previous state untouched.
- **Nothing is dropped silently.** Each line of the source file ends up as exactly one of: a loaded event, a quarantined line with a reason, or a duplicate of an earlier event. `lines read = loaded + quarantined + duplicates` is checked on every load and recorded in `raw.load_log`.
- **Bad input does not stop the run.** Lines that are not valid events go to `raw.quarantine` with the reason and the original text.

## Raw layer

| Table | One row per | Purpose |
|---|---|---|
| `raw.events` | GitHub event | The event as received; `payload` kept as JSON |
| `raw.quarantine` | Rejected line | Reason and original text, for inspection |
| `raw.load_log` | Loaded hour | Counts for reconciliation |

## Run it

Requires [uv](https://docs.astral.sh/uv/) and Python 3.13.

```console
uv sync
uv run ghaw ingest --hour 2026-11-25-15      # downloads about 5 MB
uv run pytest
```

The warehouse is a DuckDB file at `data/warehouse.duckdb` (override with `--database` or `GHAW_DATABASE`).

## Planned

| Step | What |
|---|---|
| 1 | Ingest one hour end to end (done) |
| 2 | Backfill a range of hours, schema drift detection |
| 3 | dbt models: staging and a star schema, with tests |
| 4 | Airflow workflow and a daily scheduled run |
| 5 | Public dashboard and data-quality report |
| 6 | Incremental models, late data, retention, alerts |
| 7 | Spark benchmark over months of history |
| 8 | The same dbt project on Snowflake |

Design notes, one per step, are in [docs/design-notes](docs/design-notes).

## Licence

Apache-2.0. GH Archive data is published under [CC-BY-4.0](https://www.gharchive.org/).
