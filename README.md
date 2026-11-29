# gh-activity-warehouse

A data pipeline that loads public GitHub activity from [GH Archive](https://www.gharchive.org/) into a warehouse, one UTC hour at a time, and accounts for every record it reads.

**Status: early.** Loading works: single hours and ranges can be downloaded, validated and loaded, repeatedly and safely, and changes in the source are recorded. Modelling, scheduling, published data quality and the public dashboard are planned below and not built yet.

## What works today

```console
$ uv run ghaw backfill --from 2026-11-28-0 --to 2026-11-28-23
2026-11-28-0   loaded     4166 events, 0 quarantined, 0 duplicates, 0 drift
...
2026-11-28-10  loaded     4329 events, 1 quarantined, 0 duplicates, 0 drift
...
24 hours: 24 loaded, 0 skipped, 0 not published, 0 failed; 106847 events in 92 s

$ uv run ghaw status
hours loaded        27 (2026-11-28-0 to 2026-11-29-2)
hours missing       0
lines read          119827
events loaded       119824
lines quarantined   3
duplicates dropped  0
drift findings      0
```

- **Repeat-safe loads.** An hour is replaced as a whole inside one transaction: delete the hour, insert the hour, record the load. Running the same hour twice gives the same result, and a failure part-way leaves the previous state untouched.
- **Nothing is dropped silently.** Each line of the source file ends up as exactly one of: a loaded event, a quarantined line with a reason, or a duplicate of an earlier event. `lines read = loaded + quarantined + duplicates` is checked on every load and recorded in `raw.load_log`.
- **Bad input does not stop the run.** Lines that are not usable events go to `raw.quarantine` with the reason and the original text. The three quarantined lines above are real: fork events that arrived with an empty `repo`.
- **Backfills survive bad hours.** A range is loaded hour by hour; a failed hour is reported and the rest continue. Hours the source never published are listed as missing.
- **Source changes are noticed.** New event types and new fields are recorded in `raw.schema_drift` against a reviewed baseline, and the events are still loaded.

## Raw layer

| Table | One row per | Purpose |
|---|---|---|
| `raw.events` | GitHub event | The event as received; `payload` kept as JSON |
| `raw.quarantine` | Rejected line | Reason and original text, for inspection |
| `raw.schema_drift` | New event type or field, per hour | What changed at the source, with a count and an example |
| `raw.load_log` | Loaded hour | Counts for reconciliation |

## Run it

Requires [uv](https://docs.astral.sh/uv/) and Python 3.13.

```console
uv sync
uv run ghaw ingest --hour 2026-11-25-15      # one hour, about 5 MB
uv run ghaw backfill --from 2026-11-28-0 --to 2026-11-28-23
uv run ghaw status
uv run pytest
```

The warehouse is a DuckDB file at `data/warehouse.duckdb` (override with `--database` or `GHAW_DATABASE`).

## Planned

| Step | What |
|---|---|
| 1 | Ingest one hour end to end (done) |
| 2 | Backfill a range of hours, schema drift detection (done) |
| 3 | dbt models: staging and a star schema, with tests |
| 4 | Airflow workflow and a daily scheduled run |
| 5 | Public dashboard and data-quality report |
| 6 | Incremental models, late data, retention, alerts |
| 7 | Spark benchmark over months of history |
| 8 | The same dbt project on Snowflake |

Design notes, one per step, are in [docs/design-notes](docs/design-notes).

## Licence

Apache-2.0. GH Archive data is published under [CC-BY-4.0](https://www.gharchive.org/).
