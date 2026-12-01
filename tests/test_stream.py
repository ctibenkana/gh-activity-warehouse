"""The streaming logic that needs no Kafka: storing a batch and the position together."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from ghaw.cli import main
from ghaw.hours import ArchiveHour
from ghaw.stream import (
    StreamMessage,
    apply_batch,
    compare_with_batch,
    ensure_tables,
    partition_key,
    stored_offsets,
)
from ghaw.warehouse import connect, load_hour
from tests.conftest import make_event

TOPIC = "github.events"


@pytest.fixture
def db() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = connect(":memory:")
    ensure_tables(connection)
    yield connection
    connection.close()


def message(offset: int, value: Any, partition: int = 0, source: str = "test") -> StreamMessage:
    if isinstance(value, dict):
        value = json.dumps(value)
    if isinstance(value, str):
        value = value.encode()
    return StreamMessage(TOPIC, partition, offset, value, source)


def count(db: duckdb.DuckDBPyConnection, table: str) -> int:
    row = db.execute(f"SELECT count(*) FROM {table}").fetchone()  # noqa: S608
    assert row is not None
    return int(row[0])


def test_events_and_the_position_are_stored_together(db: duckdb.DuckDBPyConnection) -> None:
    result = apply_batch(
        db,
        [
            message(0, make_event("1")),
            message(1, make_event("2")),
            message(0, make_event("3"), partition=1),
        ],
    )

    assert (result.messages, result.events_inserted) == (3, 3)
    assert result.reconciles
    assert count(db, "stream.events") == 3
    assert stored_offsets(db, TOPIC) == {0: 2, 1: 1}


def test_a_batch_delivered_twice_is_applied_once(db: duckdb.DuckDBPyConnection) -> None:
    batch = [message(0, make_event("1")), message(1, make_event("2"))]
    apply_batch(db, batch)

    again = apply_batch(db, batch)

    assert (again.already_applied, again.events_inserted) == (2, 0)
    assert again.reconciles
    assert count(db, "stream.events") == 2
    assert stored_offsets(db, TOPIC) == {0: 2}


def test_a_redelivery_that_overlaps_new_messages_only_adds_the_new_ones(
    db: duckdb.DuckDBPyConnection,
) -> None:
    apply_batch(db, [message(0, make_event("1")), message(1, make_event("2"))])

    result = apply_batch(db, [message(1, make_event("2")), message(2, make_event("3"))])

    assert (result.already_applied, result.events_inserted) == (1, 1)
    assert count(db, "stream.events") == 3
    assert stored_offsets(db, TOPIC) == {0: 3}


def test_an_event_sent_twice_is_stored_once(db: duckdb.DuckDBPyConnection) -> None:
    # The same event at two different offsets: once inside a batch, once later.
    first = apply_batch(db, [message(0, make_event("1")), message(1, make_event("1"))])
    second = apply_batch(db, [message(2, make_event("1"))])

    assert (first.events_inserted, first.duplicates) == (1, 1)
    assert (second.events_inserted, second.duplicates) == (0, 1)
    assert first.reconciles
    assert second.reconciles
    assert count(db, "stream.events") == 1
    # The position still moves past the duplicates, so they are not read again.
    assert stored_offsets(db, TOPIC) == {0: 3}


def test_unusable_messages_become_dead_letters_and_do_not_stop_the_batch(
    db: duckdb.DuckDBPyConnection,
) -> None:
    result = apply_batch(
        db,
        [
            message(0, "{not json"),
            message(1, make_event("1")),
            message(2, make_event("2", actor=None)),
            StreamMessage(TOPIC, 0, 3, None, "test"),
            StreamMessage(TOPIC, 0, 4, b"\xff\xfe", "test"),
        ],
    )

    assert (result.events_inserted, result.dead_letters) == (1, 4)
    assert result.reconciles
    reasons = db.execute(
        "SELECT kafka_offset, reason FROM stream.dead_letters ORDER BY kafka_offset"
    ).fetchall()
    assert reasons == [
        (0, "invalid_json"),
        (2, "missing_actor"),
        (3, "empty_message"),
        (4, "invalid_utf8"),
    ]
    assert stored_offsets(db, TOPIC) == {0: 5}


def test_a_failed_batch_leaves_neither_events_nor_position(
    db: duckdb.DuckDBPyConnection,
) -> None:
    apply_batch(db, [message(0, make_event("1"))])
    # Make the last statement of the next batch fail.
    db.execute("ALTER TABLE stream.batches RENAME TO batches_moved")

    with pytest.raises(duckdb.Error):
        apply_batch(db, [message(1, make_event("2")), message(2, "{not json")])

    assert count(db, "stream.events") == 1
    assert count(db, "stream.dead_letters") == 0
    assert stored_offsets(db, TOPIC) == {0: 1}


def test_each_event_keeps_where_it_came_from(db: duckdb.DuckDBPyConnection) -> None:
    apply_batch(db, [message(7, make_event("1"), partition=2, source="gharchive:2026-11-25-15")])

    row = db.execute(
        "SELECT source, kafka_topic, kafka_partition, kafka_offset, payload->>'action' "
        "FROM stream.events"
    ).fetchone()

    assert row == ("gharchive:2026-11-25-15", TOPIC, 2, 7, "started")


def test_events_of_one_repository_share_a_partition_key() -> None:
    one = partition_key(json.dumps(make_event("1")))
    same_repo = partition_key(json.dumps(make_event("2")))
    other_repo = partition_key(json.dumps(make_event("3", repo={"id": 21, "name": "a/b"})))

    assert one == same_repo == b"20"
    assert other_repo == b"21"
    assert partition_key("{not json") is None


def test_the_stream_is_compared_with_the_batch_load_of_the_same_hour(
    db: duckdb.DuckDBPyConnection, write_hour_file: Any
) -> None:
    hour = ArchiveHour.parse("2026-11-25-15")
    source = f"gharchive:{hour}"
    load_hour(db, hour, write_hour_file([make_event("1"), make_event("2"), make_event("3")]))
    apply_batch(db, [message(0, make_event("1"), source=source)])
    apply_batch(db, [message(1, make_event("9"), source=source)])

    result = compare_with_batch(db, source, hour.start)

    assert (result.batch_events, result.stream_events) == (3, 2)
    assert (result.missing_from_stream, result.missing_from_batch) == (2, 1)
    assert not result.identical

    apply_batch(db, [message(2, make_event("2"), source=source)])
    apply_batch(db, [message(3, make_event("3"), source=source)])
    db.execute("DELETE FROM stream.events WHERE event_id = '9'")
    assert compare_with_batch(db, source, hour.start).identical


def test_compare_command_fails_when_the_hour_was_never_batch_loaded(
    tmp_path: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    database = str(tmp_path / "w.duckdb")

    code = main(["stream", "compare", "--database", database, "--hour", "2026-11-25-15"])

    assert code == 1
    assert "holds nothing" in capsys.readouterr().err
