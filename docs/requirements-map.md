# Requirements map

This project was scoped from twelve data engineering job adverts collected in November 2026, most of them for senior roles. Their requirements were tallied, and the most common ones decided what was built. This page shows each requirement, how many of the twelve adverts name it, and where in the repository it is demonstrated, or that it is not.

Adverts: OKX, Nansen, Mode Mobile, Proxify, Gemini, Discord, Sezzle, Roam (via Arc), StellarTech, Aspire, Supabase, Softgic.

## Covered

| Requirement | Adverts (of 12) | Where | Evidence |
|---|---|---|---|
| Data quality: tests, validation, monitoring, alerting | 12 | [quality.py](../src/ghaw/quality.py), [transform/tests](../transform/tests), [live quality page](https://ctibenkana.github.io/gh-activity-warehouse/quality.html) | Seven published checks; 39 dbt data tests and 5 unit tests; Discord alerts; [note 5](design-notes/05-published-quality-and-dashboard.md) |
| Python | 11 | [src/ghaw](../src/ghaw) | Typed (mypy strict), linted, 59 tests |
| SQL, advanced | 10 | [transform/models](../transform/models) | Window functions, slowly changing dimension, incremental model, reconciliation tests |
| Data modelling | 8 | [marts](../transform/models/marts) | Star schema; repository dimension with history; [note 3](design-notes/03-models-and-star-schema.md) |
| dbt | 6 | [transform/](../transform) | Sources, seeds, incremental model, generic, singular and unit tests |
| Batch pipelines | most | [ghaw_daily.py](../orchestration/dags/ghaw_daily.py) | Daily scheduled run, repeat-safe hourly loads, backfill; [note 1](design-notes/01-hourly-ingestion.md), [note 2](design-notes/02-backfill-and-drift.md) |
| Spark | 6 | [benchmark/](../benchmark) | PySpark job over a full day of 2025 data, compared with DuckDB; [note 7](design-notes/07-spark-benchmark.md) |
| Airflow | 5 | [orchestration/](../orchestration) | DAG with retries, templated dates and failure handling. Runs once a day in a single process; there is no Airflow server ([note 4](design-notes/04-airflow-and-the-daily-run.md)) |
| CI/CD, version control, pipeline testing | 5 | [.github/workflows](../.github/workflows) | Format, lint, types and tests on every push; locked dependencies; pinned actions |
| Incremental loads, reprocessing, late data | 2 | [int_events.sql](../transform/models/intermediate/int_events.sql) | Changed hours replaced as a whole, however old; retention; [note 6](design-notes/06-incremental-retention-alerts.md) |
| Schema change handling | implied by several | [drift.py](../src/ghaw/drift.py) | New event types and fields recorded against a reviewed baseline |
| Reliability and observability of pipelines | 2 | [live quality page](https://ctibenkana.github.io/gh-activity-warehouse/quality.html) | Freshness, completeness, volume and reconciliation, published on every run |
| Daily use of AI coding tools | 4 | this repository | Designed and directed by the author; code written with an AI coding assistant and reviewed through tests and design notes |

## Not covered

| Requirement | Adverts (of 12) | Status |
|---|---|---|
| AWS | 8 | Not used. The project runs on free services (GitHub Actions, GitHub Pages). An AWS deployment with Terraform is planned |
| Streaming (Kafka named by 4, Flink by 2) | 6 | Partly. Events go through Kafka into the warehouse with each event stored once, tested against a real broker and checked against the batch load ([design note 8](design-notes/08-streaming-through-kafka.md)). A live producer polls GitHub's events feed in scheduled sessions of a few minutes ([design note 9](design-notes/09-live-streaming-sessions.md)). It is not a continuous stream and there is no permanent broker. Flink is not used |
| BigQuery | 5 | Not used. The warehouse is DuckDB. BigQuery's no-billing sandbox does not allow the updates that incremental loads need |
| Snowflake | 5 | Not used yet. Running the same dbt project on Snowflake is planned |
| Redshift | 4 | Not used |
| Terraform / infrastructure as code | 4 | Not in this repository |
| Large volumes in production (terabytes or billions of events a day) | 5 | Not demonstrated. The daily feed is about 100,000 events. The benchmark processes one full-size day, which is gigabytes, not terabytes |
| ML feature pipelines, feature stores | 5 | Not built |
| Dagster | 3 | Not used (Airflow was chosen: 5 adverts against 3) |
| ClickHouse | 2 | Not used |
| Kubernetes | 2 | Not in this repository |
| Data governance, lineage tooling | 4 | Only what dbt provides: documented models and a dependency graph |

## How tools were chosen

1. The tool named by the most adverts wins its category.
2. One tool per category, used in depth.
3. The always-on version must run on services that are free without a time limit.
4. Development must fit on a 16 GB laptop.

Rule 3 is why the warehouse is DuckDB: Snowflake and Redshift, which lead the count, offer trials only.
