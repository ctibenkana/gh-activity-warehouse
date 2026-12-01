"""The streaming path against a real Kafka broker.

Skipped unless GHAW_KAFKA_BOOTSTRAP is set (CI sets it; locally, start the
broker in streaming/compose.yml and export GHAW_KAFKA_BOOTSTRAP=localhost:9092).
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

from ghaw.live import Response
from ghaw.stream import (
    BatchResult,
    consume,
    ensure_topic,
    produce_file,
    produce_live,
    stored_offsets,
)
from ghaw.warehouse import connect
from tests.conftest import make_event

BOOTSTRAP = os.environ.get("GHAW_KAFKA_BOOTSTRAP", "")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="GHAW_KAFKA_BOOTSTRAP is not set")

WriteFile = Callable[[list[Any]], Path]
EVENTS = 200


@pytest.fixture(scope="module", autouse=True)
def broker_is_up() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    deadline = time.monotonic() + 90
    while True:
        try:
            admin.list_topics(timeout=5)
            return
        except KafkaException:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


@pytest.fixture
def topic() -> str:
    name = f"test.{uuid.uuid4().hex[:12]}"
    ensure_topic(BOOTSTRAP, name, partitions=3)
    return name


@pytest.fixture
def db() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = connect(":memory:")
    yield connection
    connection.close()


@pytest.fixture
def hour_file(write_hour_file: WriteFile) -> Path:
    """200 events over 40 repositories, plus one broken line and one repeated event."""
    lines: list[Any] = [
        make_event(
            str(number), repo={"id": 1000 + number % 40, "name": f"owner/repo-{number % 40}"}
        )
        for number in range(EVENTS)
    ]
    lines.append("{not json")
    lines.append(lines[0])
    return write_hour_file(lines)


def count(db: duckdb.DuckDBPyConnection, sql: str) -> int:
    row = db.execute(sql).fetchone()
    assert row is not None
    return int(row[0])


def run(db: duckdb.DuckDBPyConnection, topic: str, group: str = "test", **options: Any) -> Any:
    return consume(db, BOOTSTRAP, topic, group=f"{topic}.{group}", idle_seconds=5, **options)


def test_a_file_goes_through_kafka_into_the_warehouse(
    db: duckdb.DuckDBPyConnection, topic: str, hour_file: Path
) -> None:
    sent = produce_file(BOOTSTRAP, topic, hour_file, "test-file")

    summary = run(db, topic, batch_size=50)

    assert sent.messages == EVENTS + 2
    assert summary.messages == EVENTS + 2
    assert (summary.events_inserted, summary.duplicates, summary.dead_letters) == (EVENTS, 1, 1)
    assert sum(summary.lag.values()) == 0
    assert sum(stored_offsets(db, topic).values()) == EVENTS + 2
    assert count(db, "SELECT count(*) FROM stream.events WHERE source = 'test-file'") == EVENTS
    assert count(db, "SELECT count(DISTINCT kafka_partition) FROM stream.events") > 1
    # Every repository's events are in one partition, so they were read in order.
    assert (
        count(
            db,
            "SELECT count(*) FROM (SELECT repo_id FROM stream.events GROUP BY repo_id "
            "HAVING count(DISTINCT kafka_partition) > 1)",
        )
        == 0
    )


def test_the_position_comes_from_the_warehouse_not_from_kafka(
    db: duckdb.DuckDBPyConnection, topic: str, hour_file: Path
) -> None:
    produce_file(BOOTSTRAP, topic, hour_file, "test-file")
    run(db, topic)

    # A new consumer group has no position in Kafka and would start from the
    # beginning. The warehouse says everything is read, so nothing is read again.
    # This is also the state after a crash between the warehouse commit and the
    # Kafka commit.
    as_new_group = run(db, topic, group="another")
    assert as_new_group.messages == 0

    # The opposite: Kafka says the first group has read everything, but this
    # warehouse is empty, so everything is read.
    empty = connect(":memory:")
    try:
        into_empty = run(empty, topic)
    finally:
        empty.close()
    assert into_empty.events_inserted == EVENTS


def test_a_consumer_that_dies_part_way_is_continued_without_loss_or_repeats(
    db: duckdb.DuckDBPyConnection, topic: str, hour_file: Path
) -> None:
    produce_file(BOOTSTRAP, topic, hour_file, "test-file")

    def die_after_first_batch(_result: BatchResult) -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run(db, topic, batch_size=50, on_batch=die_after_first_batch)
    after_crash = count(db, "SELECT sum(messages) FROM stream.batches")
    assert 0 < after_crash < EVENTS + 2

    resumed = run(db, topic, batch_size=50)

    assert after_crash + resumed.messages == EVENTS + 2
    assert resumed.already_applied == 0
    assert count(db, "SELECT count(*) FROM stream.events") == EVENTS
    assert count(db, "SELECT count(*) FROM stream.dead_letters") == 1


def test_a_file_sent_twice_adds_nothing_the_second_time(
    db: duckdb.DuckDBPyConnection, topic: str, hour_file: Path
) -> None:
    produce_file(BOOTSTRAP, topic, hour_file, "test-file")
    run(db, topic)
    produce_file(BOOTSTRAP, topic, hour_file, "test-file")

    second = run(db, topic)

    assert (second.events_inserted, second.duplicates) == (0, EVENTS + 1)
    assert count(db, "SELECT count(*) FROM stream.events") == EVENTS


def test_the_live_feed_goes_through_kafka_with_each_event_stored_once(
    db: duckdb.DuckDBPyConnection, topic: str
) -> None:
    # Two polls of a scripted feed whose windows overlap, as GitHub's do.
    windows = [
        [make_event(str(number), created_at=f"2026-12-01T10:00:{number:02d}Z") for number in span]
        for span in (range(0, 30), range(20, 50))
    ]

    def fetch(url: str, _headers: Any) -> Response:
        body = windows.pop(0) if "page=1" in url and windows else []
        # No pause between polls, so one second is enough for both windows.
        return Response(200, {"x-poll-interval": "0"}, json.dumps(body).encode())

    sent = produce_live(BOOTSTRAP, topic, seconds=1, fetch=fetch)
    summary = run(db, topic)

    assert (sent.events_received, sent.already_sent, sent.events_sent) == (60, 10, 50)
    assert (summary.messages, summary.events_inserted, summary.duplicates) == (50, 50, 0)
    assert count(db, "SELECT count(*) FROM stream.events WHERE source = 'github-api'") == 50
    assert count(db, "SELECT count(*) FROM stream.consumer_runs WHERE messages_waiting = 0") == 1
