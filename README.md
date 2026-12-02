# gh-activity-warehouse

A data pipeline that loads public GitHub activity from [GH Archive](https://www.gharchive.org/) into a warehouse, one UTC hour at a time, and accounts for every record it reads.

**Live:** [dashboard](https://ctibenkana.github.io/gh-activity-warehouse/) · [data quality](https://ctibenkana.github.io/gh-activity-warehouse/quality.html), rebuilt by the daily run.

**Status:** all planned steps but one are done. The exception is running the same models on Snowflake, which has not been started. What the project does and does not demonstrate is listed in the [requirements map](docs/requirements-map.md).

## What works today

```console
$ uv run ghaw backfill --from 2026-11-28-0 --to 2026-11-28-23
2026-11-28-0   loaded     4166 events, 0 quarantined, 0 duplicates, 0 drift
...
2026-11-28-10  loaded     4329 events, 1 quarantined, 0 duplicates, 0 drift
...
24 hours: 24 loaded, 0 skipped, 0 not published, 0 failed; 106847 events in 92 s

$ uv run ghaw transform                        # build and test the dbt models
uv run ghaw prune --keep-days 14             # delete raw data older than 14 days
uv run ghaw publish                          # write site/index.html and site/quality.html
uv run ghaw status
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

## Layers

| Layer | Tables | Built by |
|---|---|---|
| `raw` | `events`, `quarantine`, `schema_drift`, `load_log` | `ghaw ingest`, `ghaw backfill`; events and quarantine are kept for 14 days |
| `staging` | `stg_events`: one row per event, cleaned; merge and bot rules defined once | dbt, a view over the raw data still kept |
| `intermediate` | `int_events`: one slim row per event, kept permanently, updated incrementally | dbt |
| `marts` | `fact_events`, `dim_date`, `dim_actor`, `dim_repository`, `repo_daily_activity`, `trending_repositories` | dbt, rebuilt from `int_events` |
| `stream` | `events`, `dead_letters`, `offsets`, `batches`, `consumer_runs` | `ghaw stream consume`; events are kept for 7 days |
| `staging`, `marts` | `stg_stream_events`, `fact_stream_events`, `stream_sessions`, `events_unified` | dbt, from the stream tables; see [Streaming](#streaming) |

Raw payloads are bulky and can be fetched again, so they are pruned after 14 days. `int_events` is what keeps history: each run reprocesses exactly the hours that were loaded or reloaded since the last one, however old, and replaces each as a whole.

`dim_repository` keeps history: a repository that is renamed gets a new version, and events stay attached to the name they happened under. In one real day, 43 repositories changed name.

```console
$ uv run ghaw transform
...
Done. PASS=81 WARN=0 ERROR=0 SKIP=0 TOTAL=81
```

The 81 are 13 models and seeds, 61 data tests and 7 unit tests. They include checks that every event in the raw layer is in the fact table, that the fact table has exactly one row per event, and that the daily summary adds up to the fact.

## Daily run

An Airflow DAG ([orchestration/dags/ghaw_daily.py](orchestration/dags/ghaw_daily.py)) loads yesterday, fills gaps from the last three days, rebuilds and tests the models, prunes old raw data, reports status and publishes the pages. A failed run or a failed check sends a Discord alert.

It runs every day in [GitHub Actions](.github/workflows/daily.yml). The run is requested four times a day, starting at 02:30 UTC, because GitHub starts scheduled runs late (the first one started nine and a half hours late); a repeated run reloads the same day and changes nothing. There is no Airflow server: the workflow executes one run of the DAG in a single process with `airflow dags test` and then shuts down. The DAG file is an ordinary one and would run unchanged on a real Airflow deployment. [Design note 4](docs/design-notes/04-airflow-and-the-daily-run.md) says what this approach does and does not show.

Between runs the warehouse file is kept in the GitHub Actions cache. That is interim storage, not durable.

## Published pages

Each run ends by writing two pages to GitHub Pages:

- **Dashboard:** events per day, events by type, most starred repositories.
- **Data quality:** seven checks (freshness, completeness, reconciliation, quarantine rate, schema drift, volume, model tests) with their results, plus loads by day, quarantine reasons and drift.

The quality page is published even when the run fails, so it shows the failure and not yesterday's good result.

## Benchmark

The daily feed is small, so volume is shown separately. The same aggregation was run with DuckDB and with Spark over one full day of March 2025 data on a 4-core GitHub runner:

| Input | DuckDB 2.0.0 | Spark 4.3.0 | Agreement |
|---|---|---|---|
| 24 files, 2.93 GB compressed, 6,005,190 events | 47.7 s | 64.5 s | Identical totals |

One run each, so the gap is not a ranking. [Design note 7](docs/design-notes/07-spark-benchmark.md) explains what this does and does not show.

## Run it

Requires [uv](https://docs.astral.sh/uv/) and Python 3.13.

```console
uv sync
uv run ghaw ingest --hour 2026-11-25-15      # one hour, about 5 MB
uv run ghaw backfill --from 2026-11-28-0 --to 2026-11-28-23
uv run ghaw transform                        # build and test the dbt models
uv run ghaw prune --keep-days 14             # delete raw data older than 14 days
uv run ghaw publish                          # write site/index.html and site/quality.html
uv run ghaw status
uv run pytest
```

The warehouse is a DuckDB file at `data/warehouse.duckdb` (override with `--database` or `GHAW_DATABASE`).

## Streaming

The same events can also arrive through Kafka. A producer sends an hourly file to a topic, one message per event, and a consumer loads the topic into the warehouse:

```sh
docker compose -f streaming/compose.yml up -d   # a local broker
uv run ghaw stream produce --hour 2026-11-30-12
uv run ghaw stream consume
uv run ghaw stream compare --hour 2026-11-30-12   # the stream against the batch load
```

The consumer stores its position in the warehouse in the same transaction as the events, so a batch that Kafka delivers twice is applied once, and a crash cannot leave a batch half stored. CI runs this against a real broker on every change and sends one real hour through it: 6,824 events by batch, the same 6,824 through Kafka. [Design note 8](docs/design-notes/08-streaming-through-kafka.md) has the reasoning.

There is also a live source. `ghaw stream produce-live` polls GitHub's public events feed and sends each new event once. A [scheduled workflow](.github/workflows/streaming.yml) runs a session of a few minutes twice a day, with its own short-lived broker, and the [data-quality page](https://ctibenkana.github.io/gh-activity-warehouse/quality.html) lists the sessions. The first one stored 391 events in half a second each from Kafka to the warehouse, but the events were a median of nearly six hours old when GitHub published them. So the pipeline is fast and the data is not fresh; [design note 9](docs/design-notes/09-live-streaming-sessions.md) explains. This is not a continuous stream: a broker that is always on costs money.

Streamed events are part of the dbt models. They are cleaned with the same rules as batch events, `fact_stream_events` records how long each took and whether the batch layer has it too, and `events_unified` gives one row per event from either path, with the batch copy winning. The batch tables and the dashboard are unchanged by the stream. [Design note 10](docs/design-notes/10-streamed-events-in-the-models.md) says why.

## Planned

| Step | What |
|---|---|
| 1 | Ingest one hour end to end (done) |
| 2 | Backfill a range of hours, schema drift detection (done) |
| 3 | dbt models: staging and a star schema, with tests (done) |
| 4 | Airflow workflow and a daily scheduled run (done) |
| 5 | Public dashboard and data-quality report (done) |
| 6 | Incremental models, late data, retention, alerts (done) |
| 7 | Spark benchmark on a full-size day (done; one day, not months) |
| 8 | The same dbt project on Snowflake (not started) |
| 9 | A streaming path through Kafka, checked against the batch load (done; replayed files, not a live source) |
| 10 | A live producer and scheduled streaming sessions (done; a few minutes twice a day, not continuous) |
| 11 | Streamed events in the dbt models (done) |

Design notes, one per step, are in [docs/design-notes](docs/design-notes).

## Licence

Apache-2.0. GH Archive data is published under [CC-BY-4.0](https://www.gharchive.org/).
