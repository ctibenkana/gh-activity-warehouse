# 7. A Spark benchmark on a full-size day

## What it does

`benchmark/aggregate.py` computes repository activity per day (the same measures as the `repo_daily_activity` model) directly from raw GH Archive files, with either Spark or DuckDB. A manual GitHub workflow downloads one day of files, runs both, and checks that they agree.

## Why it exists

The daily feed is now about 100,000 events a day. That says nothing about whether the approach holds at the volumes the source had a year earlier, or about Spark, which the daily pipeline has no reason to use. The benchmark answers both with a measurement instead of a claim.

## Result

One run of each engine on 12 March 2025, on a GitHub-hosted runner (4 cores, 16 GB memory):

| | |
|---|---|
| Input | 24 hourly files, 2.93 GB compressed JSON |
| Distinct events | 6,005,190 |
| Output | 1,074,581 repository-day rows |
| DuckDB 2.0.0 | 47.7 s (about 126,000 events per second) |
| Spark 4.3.0 (PySpark, local mode, 4 cores) | 64.5 s (about 93,000 events per second) |
| Agreement | Identical totals for all ten measures and the row count |

Times cover reading the compressed files, removing duplicate events by ID, aggregating, and writing Parquet. Downloading (10 s) is not included.

## How to read it

- **It is one run each, on one day.** There is no repetition and no spread, so the difference between 48 and 65 seconds should be read as "the same order", not as a ranking.
- **Both finish a full 2025 day in about a minute on a free machine.** At this volume a single machine is enough, and the daily pipeline's choice of DuckDB costs nothing in speed.
- **This is not a case for or against Spark.** Spark's advantage is spreading work across many machines when the data does not fit on one. One day of this data fits comfortably. On a single machine Spark also pays a start-up and coordination cost that a library like DuckDB does not.
- **Gzip limits both engines.** A gzipped file cannot be split, so each of the 24 files is read by one core from start to finish. With four cores, at most four files are read at a time, whatever the engine.
- **It is gigabytes, not terabytes.** A month would be roughly thirty times this input. That has not been run.

## Decisions, and the alternatives

### The same question for both engines, checked

Both read the same files, apply the same rules (including the two ways GitHub has reported a merged pull request), and remove duplicates by event ID. `compare.py` fails the run if any total differs.

- **Why:** a speed comparison between two programs that compute different things is meaningless, and the agreement is itself evidence that each implementation is right.

### An explicit schema, only the fields needed

Each engine is told the six fields the aggregation uses. Neither infers a schema or parses the rest of the payload.

- **Why:** schema inference in Spark means an extra pass over all the data. Payloads are most of every file and none of this aggregation's input.
- **Consequence:** this is the favourable case for both engines. A job that needed the full payloads would be slower.

### Its own environment, and not part of the daily run

PySpark is about 300 MB with its own Java requirement, so it is installed from `benchmark/pyproject.toml` and never by the pipeline. The workflow is started by hand.

### Raw files in, Parquet out; the warehouse is not involved

The benchmark does not load anything into the warehouse. Note 1 measured that storing one busy 2023 hour with full payloads takes about 700 MB there; a day would be many gigabytes.

## Run it

```console
gh workflow run benchmark.yml -f date=2025-03-12 -f hours=24
```

Locally, with Java 17 or 21 and a directory of `.json.gz` files:

```console
cd benchmark
uv run python aggregate.py --engine duckdb --data DIR --out OUT
uv run python aggregate.py --engine spark  --data DIR --out OUT
uv run python compare.py OUT 2025-03-12 24 0
```
