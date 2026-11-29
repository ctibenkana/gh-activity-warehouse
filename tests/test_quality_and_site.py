from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ghaw.cli import main
from ghaw.hours import ArchiveHour, hours_between
from ghaw.quality import (
    FAIL,
    PASS,
    WARN,
    check_completeness,
    check_dbt,
    check_drift,
    check_freshness,
    check_quarantine,
    check_reconciliation,
    check_volume,
    overall,
    run_checks,
)
from ghaw.site import bar_list, column_chart
from ghaw.warehouse import connect, load_hour
from tests.conftest import make_event

WriteFile = Callable[[list[Any]], Path]
NOW = datetime(2026, 11, 26, 3, 0, tzinfo=UTC)


@pytest.fixture
def db() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = connect(":memory:")
    yield connection
    connection.close()


def log_hours(db: duckdb.DuckDBPyConnection, first: str, last: str, events: int = 100) -> None:
    """Record loads without files: the checks only read raw.load_log."""
    for hour in hours_between(ArchiveHour.parse(first), ArchiveHour.parse(last)):
        db.execute(
            "INSERT INTO raw.load_log VALUES (?, 'run', 1, ?, ?, 0, 0, ?)",
            [hour.start, events, events, hour.start],
        )


def test_freshness_thresholds(db: duckdb.DuckDBPyConnection) -> None:
    assert check_freshness(db, NOW).status == FAIL  # nothing loaded
    log_hours(db, "2026-11-25-23", "2026-11-25-23")
    assert check_freshness(db, NOW).status == PASS  # 4 hours old
    assert check_freshness(db, datetime(2026, 11, 27, 6, tzinfo=UTC)).status == WARN  # 31 hours
    assert check_freshness(db, datetime(2026, 11, 28, 6, tzinfo=UTC)).status == FAIL  # 55 hours


def test_completeness_notices_a_missing_hour(db: duckdb.DuckDBPyConnection) -> None:
    log_hours(db, "2026-11-25-0", "2026-11-25-5")
    assert check_completeness(db).status == PASS
    db.execute("DELETE FROM raw.load_log WHERE hour(source_hour AT TIME ZONE 'UTC') = 3")
    result = check_completeness(db)
    assert result.status == WARN
    assert "5 of 6 hours" in result.detail
    assert "1 missing" in result.detail


def test_reconciliation_fails_when_a_line_is_unaccounted_for(
    db: duckdb.DuckDBPyConnection,
) -> None:
    log_hours(db, "2026-11-25-0", "2026-11-25-1")
    assert check_reconciliation(db).status == PASS
    db.execute("UPDATE raw.load_log SET lines_read = lines_read + 1 WHERE run_id = 'run'")
    assert check_reconciliation(db).status == FAIL


def test_quarantine_and_drift_warn(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile
) -> None:
    hour = ArchiveHour.parse("2026-11-25-15")
    load_hour(db, hour, write_hour_file([make_event("1"), make_event("2")]))
    assert check_quarantine(db).status == PASS
    assert check_drift(db).status == PASS

    load_hour(
        db, hour, write_hour_file([make_event("1"), "{broken", make_event("3", type="NewEvent")])
    )
    assert check_quarantine(db).status == WARN  # 1 of 3 lines is far above 0.1%
    assert check_drift(db).status == WARN


def test_volume_compares_the_newest_complete_day_with_earlier_ones(
    db: duckdb.DuckDBPyConnection,
) -> None:
    log_hours(db, "2026-11-23-0", "2026-11-23-23", events=100)
    assert "Not enough complete days" in check_volume(db).detail
    log_hours(db, "2026-11-24-0", "2026-11-24-23", events=110)
    assert check_volume(db).status == PASS  # +10%
    log_hours(db, "2026-11-25-0", "2026-11-25-23", events=30)
    result = check_volume(db)
    assert result.status == WARN  # about -70% against the median
    assert "2026-11-25" in result.detail
    log_hours(db, "2026-11-26-0", "2026-11-26-5", events=1)
    assert "2026-11-25" in check_volume(db).detail  # a day in progress is not judged


def test_dbt_results_are_read(tmp_path: Path) -> None:
    assert check_dbt(None).status == WARN
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": [{"status": "pass"}, {"status": "success"}]}))
    assert check_dbt(path).status == PASS
    path.write_text(
        json.dumps(
            {
                "results": [
                    {"status": "fail", "unique_id": "test.ghaw.unique_fact_events_event_id.abc"},
                    {"status": "skipped"},
                ]
            }
        )
    )
    result = check_dbt(path)
    assert result.status == FAIL
    assert "1 of 2 dbt steps failed" in result.detail


def test_overall_is_the_worst_status(db: duckdb.DuckDBPyConnection) -> None:
    log_hours(db, "2026-11-25-23", "2026-11-25-23")
    results = run_checks(db, now=NOW)
    assert overall(results) == WARN  # no dbt results were given
    assert overall([r for r in results if r.name != "Model tests"]) == PASS


def test_charts_escape_names_and_label_values() -> None:
    bars = bar_list(
        [('<script>alert("x")</script>', 5, None), ("ok/repo", 10, "https://x/y")], "stars"
    )
    assert "<script>" not in bars
    assert "&lt;script&gt;" in bars
    assert '<a href="https://x/y">ok/repo</a>' in bars
    columns = column_chart([("2026-11-24", 1200), ("2026-11-25", 4000)], "events")
    assert 'data-tip="2026-11-25: 4,000 events"' in columns
    assert columns.count('class="bar"') == 2


def test_publish_writes_both_pages_from_a_real_run(
    tmp_path: Path, write_hour_file: WriteFile, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "w.duckdb"
    project = Path(__file__).resolve().parent.parent / "transform"
    path = write_hour_file([make_event("1", repo={"id": 20, "name": "ada/<b>app"}), "{broken"])
    arguments = ["--database", str(database)]
    assert main(["ingest", "--hour", "2026-11-25-15", "--file", str(path), *arguments]) == 0
    assert main(["transform", "--project-dir", str(project), *arguments]) == 0
    out = tmp_path / "site"

    assert main(["publish", "--out", str(out), "--project-dir", str(project), *arguments]) == 0

    quality = (out / "quality.html").read_text(encoding="utf-8")
    assert "invalid_json" in quality
    assert "Reconciliation" in quality
    assert "dbt models and tests passed" in quality
    dashboard = (out / "index.html").read_text(encoding="utf-8")
    # One hour is not a complete day, so the dashboard shows no figures yet.
    assert "No complete day has been loaded yet" in dashboard
    assert "<b>app" not in dashboard
    assert "PASS  Reconciliation" in capsys.readouterr().out
