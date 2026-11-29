"""Daily run of gh-activity-warehouse.

Each run handles one finished UTC day: the day before the run's logical date.

    load_day ──> fill_recent_gaps ──> transform ──> prune ──> status
                                                       └─────> publish (runs even if a step failed)

Airflow only sequences the steps. Every task is a `ghaw` command run in the
pipeline's own environment, so Airflow's dependencies and the pipeline's never
have to agree, and every step can be run by hand exactly as Airflow runs it.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TriggerRule

# The repository root; override when the DAG file is deployed somewhere else.
GHAW_HOME = os.environ.get("GHAW_HOME", str(Path(__file__).resolve().parents[2]))
# VIRTUAL_ENV points at Airflow's environment; uv must use the pipeline's instead.
GHAW = "env -u VIRTUAL_ENV uv run ghaw"

# The day being processed, and the first day of the gap-filling window.
DAY = "{{ macros.ds_add(ds, -1) }}"
GAP_WINDOW_START = "{{ macros.ds_add(ds, -3) }}"
# Raw payloads are bulky and can be fetched again from GH Archive.
RAW_RETENTION_DAYS = 14

with DAG(
    dag_id="ghaw_daily",
    description="Load yesterday's GitHub events, fill recent gaps, rebuild and test the models",
    # 02:30 UTC: GH Archive publishes each hour shortly after it ends, so by
    # then the whole previous day is normally available.
    schedule="30 2 * * *",
    start_date=datetime(2026, 11, 28),
    catchup=False,
    # Two runs writing to one DuckDB file at once would fight over its lock.
    max_active_runs=1,
    default_args={
        "cwd": GHAW_HOME,
        "append_env": True,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["ghaw"],
) as dag:
    # Reloads the whole day even if some of it is already there. Loads replace
    # an hour as a unit, so a retry or a re-run cannot duplicate anything.
    load_day = BashOperator(
        task_id="load_day",
        bash_command=f"{GHAW} backfill --from {DAY}-0 --to {DAY}-23",
    )

    # Hours that were not published yet, or failed, on earlier runs.
    fill_recent_gaps = BashOperator(
        task_id="fill_recent_gaps",
        bash_command=f"{GHAW} backfill --from {GAP_WINDOW_START}-0 --to {DAY}-23 --only-missing",
    )

    # dbt build: models and tests together. A failed test fails the run.
    transform = BashOperator(
        task_id="transform",
        bash_command=f"{GHAW} transform",
        retries=0,  # a failing test will not pass on a second try
    )

    # Deletes raw data older than the retention period. It comes after the
    # models on purpose: raw rows may only go once int_events holds them, and
    # the command checks that itself as well.
    prune = BashOperator(
        task_id="prune",
        bash_command=f"{GHAW} prune --keep-days {RAW_RETENTION_DAYS}",
        retries=0,
    )

    status = BashOperator(
        task_id="status",
        bash_command=f"{GHAW} status",
        retries=0,
    )

    # Writes the dashboard and the data-quality page. It runs whatever happened
    # upstream: the quality page is most useful on the day something failed.
    # `status` stays a separate end of the DAG so a failed step still fails the run.
    # It follows `prune` so that it never reads the file while another task writes.
    publish = BashOperator(
        task_id="publish",
        bash_command=f"{GHAW} publish --out site",
        retries=0,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    load_day >> fill_recent_gaps >> transform >> prune >> [status, publish]
