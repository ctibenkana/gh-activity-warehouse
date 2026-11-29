from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ghaw import warehouse
from ghaw.cli import main
from ghaw.hours import ArchiveHour
from ghaw.warehouse import connect, load_hour
from tests.conftest import make_event

HOUR = ArchiveHour.parse("2026-11-25-15")
OTHER_HOUR = ArchiveHour.parse("2026-11-25-16")

WriteFile = Callable[[list[Any]], Path]


@pytest.fixture
def db() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = connect(":memory:")
    yield connection
    connection.close()


def count(db: duckdb.DuckDBPyConnection, table: str) -> int:
    row = db.execute(f"SELECT count(*) FROM {table}").fetchone()  # noqa: S608
    assert row is not None
    return int(row[0])


def test_every_line_is_accounted_for(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile
) -> None:
    path = write_hour_file(
        [
            make_event("1"),
            make_event("2", type="ForkEvent", payload={"forkee": {"id": 99}}),
            make_event("1"),  # same event again
            "{broken",
            make_event("3", repo={"id": 20}),  # no repository name
            "",  # blank lines are not records
        ]
    )
    result = load_hour(db, HOUR, path)

    assert result.lines_read == 5
    assert (result.events_loaded, result.duplicates_dropped, result.lines_quarantined) == (2, 1, 2)
    assert result.reconciles
    assert count(db, "raw.events") == 2
    reasons = db.execute("SELECT reason, line_number FROM raw.quarantine ORDER BY 2").fetchall()
    assert reasons == [("invalid_json", 4), ("missing_repo", 5)]
    logged = db.execute(
        "SELECT lines_read, events_loaded, lines_quarantined, duplicates_dropped FROM raw.load_log"
    ).fetchall()
    assert logged == [(5, 2, 2, 1)]


def test_loading_the_same_hour_twice_changes_nothing(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile
) -> None:
    path = write_hour_file([make_event("1"), make_event("2"), "{broken"])
    load_hour(db, HOUR, path)
    before = db.execute(
        "SELECT event_id, event_type, payload FROM raw.events ORDER BY 1"
    ).fetchall()
    load_hour(db, HOUR, path)
    after = db.execute("SELECT event_id, event_type, payload FROM raw.events ORDER BY 1").fetchall()

    assert after == before
    assert (count(db, "raw.events"), count(db, "raw.quarantine"), count(db, "raw.load_log")) == (
        2,
        1,
        1,
    )


def test_a_corrected_file_replaces_the_hour(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile
) -> None:
    load_hour(db, HOUR, write_hour_file([make_event("1"), make_event("2"), "{broken"]))
    load_hour(db, HOUR, write_hour_file([make_event("2"), make_event("5")]))

    ids = [row[0] for row in db.execute("SELECT event_id FROM raw.events ORDER BY 1").fetchall()]
    assert ids == ["2", "5"]
    assert count(db, "raw.quarantine") == 0


def test_other_hours_are_left_alone(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile
) -> None:
    load_hour(db, OTHER_HOUR, write_hour_file([make_event("7")]))
    load_hour(db, HOUR, write_hour_file([make_event("1")]))
    load_hour(db, HOUR, write_hour_file([make_event("1")]))

    hours = db.execute(
        "SELECT event_id, hour(source_hour AT TIME ZONE 'UTC') FROM raw.events ORDER BY 1"
    ).fetchall()
    assert hours == [("1", 15), ("7", 16)]


def test_a_failed_load_keeps_the_previous_contents(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    load_hour(db, HOUR, write_hour_file([make_event("1"), make_event("2")]))

    def explode(event: Any) -> dict[str, object]:
        row = original(event)
        row["actor_id"] = "not a number"  # makes the database reject the insert
        return row

    original = warehouse._event_row
    monkeypatch.setattr(warehouse, "_event_row", explode)
    with pytest.raises(duckdb.Error):
        load_hour(db, HOUR, write_hour_file([make_event("9")]))

    ids = [row[0] for row in db.execute("SELECT event_id FROM raw.events ORDER BY 1").fetchall()]
    assert ids == ["1", "2"]
    assert count(db, "raw.load_log") == 1


def test_payload_and_times_survive_the_round_trip(
    db: duckdb.DuckDBPyConnection, write_hour_file: WriteFile
) -> None:
    payload = {"action": "opened", "pull_request": {"title": 'quotes " and \n newlines', "n": 3}}
    load_hour(db, HOUR, write_hour_file([make_event("1", payload=payload)]))

    row = db.execute(
        """
        SELECT payload ->> '$.pull_request.title', payload -> '$.pull_request.n',
               strftime(created_at AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M:%S')
        FROM raw.events
        """
    ).fetchone()
    assert row == ('quotes " and \n newlines', "3", "2026-11-25 15:00:08")


def test_command_line_loads_a_local_file(
    tmp_path: Path, write_hour_file: WriteFile, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "nested" / "warehouse.duckdb"
    path = write_hour_file([make_event("1"), "{broken"])

    code = main(
        ["ingest", "--hour", "2026-11-25-15", "--file", str(path), "--database", str(database)]
    )

    assert code == 0
    output = capsys.readouterr().out
    assert "events loaded       1" in output
    assert "reconciles          yes" in output
    with duckdb.connect(str(database), read_only=True) as check:
        assert check.execute("SELECT count(*) FROM raw.events").fetchone() == (1,)
