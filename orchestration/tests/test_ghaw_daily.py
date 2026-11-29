"""The DAG file must import cleanly and keep its shape."""

from __future__ import annotations

import importlib.util
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "ghaw_daily.py"


def load_dag():  # type: ignore[no-untyped-def]
    spec = importlib.util.spec_from_file_location("ghaw_daily", DAG_FILE)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_task_order() -> None:
    dag = load_dag()
    assert dag.dag_id == "ghaw_daily"
    upstream = {task.task_id: task.upstream_task_ids for task in dag.tasks}
    assert upstream == {
        "load_day": set(),
        "fill_recent_gaps": {"load_day"},
        "transform": {"fill_recent_gaps"},
        "prune": {"transform"},
        "status": {"prune"},
        "publish": {"prune"},
    }


def test_publish_runs_even_after_a_failure_but_the_run_still_fails() -> None:
    dag = load_dag()
    assert dag.get_task("publish").trigger_rule.value == "all_done"
    # `status` keeps the default rule, so a failed transform leaves it
    # upstream_failed and the run is marked failed.
    assert dag.get_task("status").trigger_rule.value == "all_success"


def test_only_the_loading_steps_retry() -> None:
    dag = load_dag()
    retries = {task.task_id: task.retries for task in dag.tasks}
    assert retries == {
        "load_day": 2,
        "fill_recent_gaps": 2,
        "transform": 0,
        "prune": 0,
        "status": 0,
        "publish": 0,
    }


def test_one_run_at_a_time_and_no_catchup() -> None:
    dag = load_dag()
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_commands_load_the_day_before_the_logical_date() -> None:
    dag = load_dag()
    load = dag.get_task("load_day").bash_command
    gaps = dag.get_task("fill_recent_gaps").bash_command
    assert (
        "backfill --from {{ macros.ds_add(ds, -1) }}-0 --to {{ macros.ds_add(ds, -1) }}-23" in load
    )
    assert "--from {{ macros.ds_add(ds, -3) }}-0" in gaps
    assert gaps.endswith("--only-missing")
