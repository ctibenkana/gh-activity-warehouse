"""The DAG file must import cleanly and keep its shape."""

from __future__ import annotations

import importlib.util
import itertools
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "ghaw_daily.py"


def load_dag():  # type: ignore[no-untyped-def]
    spec = importlib.util.spec_from_file_location("ghaw_daily", DAG_FILE)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_tasks_run_in_one_line() -> None:
    dag = load_dag()
    assert dag.dag_id == "ghaw_daily"
    order = [task.task_id for task in dag.topological_sort()]
    assert order == ["load_day", "fill_recent_gaps", "transform", "status"]
    for upstream, downstream in itertools.pairwise(order):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_only_the_loading_steps_retry() -> None:
    dag = load_dag()
    retries = {task.task_id: task.retries for task in dag.tasks}
    assert retries == {"load_day": 2, "fill_recent_gaps": 2, "transform": 0, "status": 0}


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
