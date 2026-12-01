"""The streaming path: GitHub events through Kafka into the warehouse.

Delivery from Kafka is at-least-once: after a crash, messages are read again.
The warehouse still ends up with each event exactly once, for two reasons:

1. The consumer's position is stored in the warehouse, in the same transaction
   as the events. Either both are saved or neither is, so a batch can never be
   half applied, and after a restart the consumer continues from the position
   the warehouse holds, not from the one Kafka remembers.
2. An event whose id is already stored is not inserted again, so an event that
   the producer sent twice is still stored once.

`apply_batch` is all of that logic and needs no Kafka to run or to test.
The functions below it are thin wrappers around the Kafka client.
"""

from __future__ import annotations

import gzip
import json
import tempfile
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from ghaw.live import Fetch, LiveResult, http_fetch, run_live
from ghaw.parse import MAX_STORED_LINE_CHARS, Event, parse_line

DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_TOPIC = "github.events"
DEFAULT_GROUP = "ghaw-warehouse"
DEFAULT_PARTITIONS = 3
SOURCE_HEADER = "source"
LIVE_SOURCE = "github-api"
# A live session uses a topic of its own: its broker is new each time, so a
# position stored for an earlier broker's topic would be wrong for it.
LIVE_TOPIC_PREFIX = "github.events.live."

_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS stream;

CREATE TABLE IF NOT EXISTS stream.events (
    event_id        VARCHAR NOT NULL,
    event_type      VARCHAR NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    actor_id        BIGINT NOT NULL,
    actor_login     VARCHAR,
    repo_id         BIGINT NOT NULL,
    repo_name       VARCHAR NOT NULL,
    org_id          BIGINT,
    org_login       VARCHAR,
    is_public       BOOLEAN,
    payload         JSON NOT NULL,
    source          VARCHAR,
    kafka_topic     VARCHAR NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    produced_at     TIMESTAMPTZ,
    batch_id        VARCHAR NOT NULL,
    consumed_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS stream.dead_letters (
    kafka_topic     VARCHAR NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    reason          VARCHAR NOT NULL,
    raw_value       VARCHAR NOT NULL,
    source          VARCHAR,
    batch_id        VARCHAR NOT NULL,
    consumed_at     TIMESTAMPTZ NOT NULL
);

-- The consumer's position: the next offset to read in each partition.
CREATE TABLE IF NOT EXISTS stream.offsets (
    kafka_topic     VARCHAR NOT NULL,
    kafka_partition INTEGER NOT NULL,
    next_offset     BIGINT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (kafka_topic, kafka_partition)
);

CREATE TABLE IF NOT EXISTS stream.batches (
    batch_id          VARCHAR NOT NULL,
    messages          BIGINT NOT NULL,
    already_applied   BIGINT NOT NULL,
    events_inserted   BIGINT NOT NULL,
    duplicates        BIGINT NOT NULL,
    dead_letters      BIGINT NOT NULL,
    consumed_at       TIMESTAMPTZ NOT NULL
);

-- One row each time the consumer ran to its end.
CREATE TABLE IF NOT EXISTS stream.consumer_runs (
    kafka_topic       VARCHAR NOT NULL,
    consumer_group    VARCHAR NOT NULL,
    started_at        TIMESTAMPTZ NOT NULL,
    finished_at       TIMESTAMPTZ NOT NULL,
    batches           BIGINT NOT NULL,
    messages          BIGINT NOT NULL,
    already_applied   BIGINT NOT NULL,
    events_inserted   BIGINT NOT NULL,
    duplicates        BIGINT NOT NULL,
    dead_letters      BIGINT NOT NULL,
    messages_waiting  BIGINT NOT NULL
);
"""


@dataclass(frozen=True)
class StreamMessage:
    """One Kafka message, reduced to what the warehouse needs."""

    topic: str
    partition: int
    offset: int
    value: bytes | None
    source: str | None = None
    produced_at: datetime | None = None


@dataclass(frozen=True)
class BatchResult:
    batch_id: str
    messages: int
    already_applied: int
    events_inserted: int
    duplicates: int
    dead_letters: int

    @property
    def reconciles(self) -> bool:
        """Every message is accounted for in exactly one of the four counts."""
        accounted = (
            self.already_applied + self.events_inserted + self.duplicates + self.dead_letters
        )
        return self.messages == accounted


def ensure_tables(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(_SCHEMA)


def stored_offsets(connection: duckdb.DuckDBPyConnection, topic: str) -> dict[int, int]:
    """The next offset to read in each partition, as the warehouse recorded it."""
    rows = connection.execute(
        "SELECT kafka_partition, next_offset FROM stream.offsets WHERE kafka_topic = ?", [topic]
    ).fetchall()
    return {int(partition): int(offset) for partition, offset in rows}


def _decode(value: bytes | None) -> tuple[str, str | None]:
    """Return the message text and, if it cannot be used at all, the reason."""
    if value is None:
        return "", "empty_message"
    try:
        return value.decode("utf-8"), None
    except UnicodeDecodeError:
        return value.decode("utf-8", errors="replace"), "invalid_utf8"


def _event_row(event: Event, message: StreamMessage) -> dict[str, object]:
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "created_at": event.created_at.astimezone(UTC).isoformat(),
        "actor_id": event.actor_id,
        "actor_login": event.actor_login,
        "repo_id": event.repo_id,
        "repo_name": event.repo_name,
        "org_id": event.org_id,
        "org_login": event.org_login,
        "is_public": event.is_public,
        "payload": json.dumps(event.payload, separators=(",", ":")),
        "source": message.source,
        "kafka_topic": message.topic,
        "kafka_partition": message.partition,
        "kafka_offset": message.offset,
        "produced_at": message.produced_at.isoformat() if message.produced_at else None,
    }


def apply_batch(
    connection: duckdb.DuckDBPyConnection, messages: Sequence[StreamMessage]
) -> BatchResult:
    """Store a batch of messages and the consumer's new position, in one transaction.

    Applying the same batch again changes nothing: its messages are below the
    stored position and are counted as already applied.
    """
    batch_id = uuid.uuid4().hex
    consumed_at = datetime.now(UTC)
    positions: dict[tuple[str, int], int] = {}
    for topic in {message.topic for message in messages}:
        for partition, offset in stored_offsets(connection, topic).items():
            positions[(topic, partition)] = offset

    already_applied = duplicates = 0
    seen_ids: set[str] = set()
    event_rows: list[dict[str, object]] = []
    dead_rows: list[list[object]] = []
    new_positions: dict[tuple[str, int], int] = {}

    for message in messages:
        key = (message.topic, message.partition)
        if message.offset < positions.get(key, 0):
            already_applied += 1
            continue
        new_positions[key] = max(new_positions.get(key, 0), message.offset + 1)

        text, problem = _decode(message.value)
        parsed: Event | str = problem if problem is not None else parse_line(text)
        if isinstance(parsed, Event):
            if parsed.event_id in seen_ids:
                duplicates += 1
                continue
            seen_ids.add(parsed.event_id)
            event_rows.append(_event_row(parsed, message))
        else:
            dead_rows.append(
                [
                    message.topic,
                    message.partition,
                    message.offset,
                    parsed,
                    text[:MAX_STORED_LINE_CHARS],
                    message.source,
                    batch_id,
                    consumed_at,
                ]
            )

    with tempfile.TemporaryDirectory(prefix="ghaw-stream-") as scratch:
        events_file = Path(scratch) / "events.ndjson"
        with events_file.open("w", encoding="utf-8") as out:
            for row in event_rows:
                out.write(json.dumps(row) + "\n")

        connection.execute("BEGIN")
        try:
            inserted = 0
            if event_rows:
                # Events already stored (sent twice, or sent again by a replay
                # from another source) are left as they are.
                rows = connection.execute(
                    """
                    INSERT INTO stream.events
                    SELECT event_id, event_type, created_at, actor_id, actor_login,
                           repo_id, repo_name, org_id, org_login, is_public,
                           CAST(payload AS JSON), source, kafka_topic, kafka_partition,
                           kafka_offset, produced_at, ?, ?
                    FROM read_json(?, format = 'newline_delimited', columns = {
                        event_id: 'VARCHAR', event_type: 'VARCHAR', created_at: 'TIMESTAMPTZ',
                        actor_id: 'BIGINT', actor_login: 'VARCHAR', repo_id: 'BIGINT',
                        repo_name: 'VARCHAR', org_id: 'BIGINT', org_login: 'VARCHAR',
                        is_public: 'BOOLEAN', payload: 'VARCHAR', source: 'VARCHAR',
                        kafka_topic: 'VARCHAR', kafka_partition: 'INTEGER',
                        kafka_offset: 'BIGINT', produced_at: 'TIMESTAMPTZ'
                    }) AS incoming
                    WHERE NOT EXISTS (
                        SELECT 1 FROM stream.events AS stored
                        WHERE stored.event_id = incoming.event_id
                    )
                    RETURNING 1
                    """,
                    [batch_id, consumed_at, str(events_file)],
                ).fetchall()
                inserted = len(rows)
            duplicates += len(event_rows) - inserted
            if dead_rows:
                connection.executemany(
                    "INSERT INTO stream.dead_letters VALUES (?, ?, ?, ?, ?, ?, ?, ?)", dead_rows
                )
            for (topic, partition), next_offset in new_positions.items():
                connection.execute(
                    """
                    INSERT INTO stream.offsets VALUES (?, ?, ?, ?)
                    ON CONFLICT (kafka_topic, kafka_partition)
                    DO UPDATE SET next_offset = excluded.next_offset,
                                  updated_at = excluded.updated_at
                    """,
                    [topic, partition, next_offset, consumed_at],
                )
            result = BatchResult(
                batch_id=batch_id,
                messages=len(messages),
                already_applied=already_applied,
                events_inserted=inserted,
                duplicates=duplicates,
                dead_letters=len(dead_rows),
            )
            if not result.reconciles:
                raise RuntimeError(f"batch does not reconcile: {result}")
            connection.execute(
                "INSERT INTO stream.batches VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    batch_id,
                    result.messages,
                    result.already_applied,
                    result.events_inserted,
                    result.duplicates,
                    result.dead_letters,
                    consumed_at,
                ],
            )
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise
    return result


@dataclass(frozen=True)
class Comparison:
    batch_events: int
    stream_events: int
    missing_from_stream: int
    missing_from_batch: int

    @property
    def identical(self) -> bool:
        return self.missing_from_stream == 0 and self.missing_from_batch == 0


def compare_with_batch(
    connection: duckdb.DuckDBPyConnection, source: str, source_hour: datetime
) -> Comparison:
    """Compare what the stream stored for `source` with the batch load of the same hour."""
    row = connection.execute(
        """
        WITH batch AS (SELECT DISTINCT event_id FROM raw.events WHERE source_hour = $hour),
             streamed AS (SELECT event_id FROM stream.events WHERE source = $source)
        SELECT (SELECT count(*) FROM batch),
               (SELECT count(*) FROM streamed),
               (SELECT count(*) FROM batch
                 WHERE event_id NOT IN (SELECT event_id FROM stream.events)),
               (SELECT count(*) FROM streamed WHERE event_id NOT IN (SELECT event_id FROM batch))
        """,
        {"hour": source_hour, "source": source},
    ).fetchone()
    if row is None:  # pragma: no cover - an aggregate always returns a row
        raise RuntimeError("comparison returned nothing")
    return Comparison(int(row[0]), int(row[1]), int(row[2]), int(row[3]))


@dataclass(frozen=True)
class StreamPruneResult:
    cutoff: datetime | None
    events_deleted: int


def prune_stream(connection: duckdb.DuckDBPyConnection, keep_days: int) -> StreamPruneResult:
    """Delete streamed events, dead letters and positions older than `keep_days`.

    "Older" is measured from the newest streamed event, not from the clock, as
    in the batch layer. Positions of topics that old belong to brokers that no
    longer exist. Batch and consumer-run records are small and are kept.
    """
    if keep_days < 1:
        raise ValueError("keep_days must be at least 1")
    row = connection.execute(
        "SELECT max(consumed_at) - to_days(?) FROM stream.events", [keep_days]
    ).fetchone()
    cutoff = row[0] if row else None
    if cutoff is None:
        return StreamPruneResult(None, 0)
    connection.execute("BEGIN")
    try:
        events = connection.execute(
            "DELETE FROM stream.events WHERE consumed_at < ? RETURNING 1", [cutoff]
        ).fetchall()
        connection.execute("DELETE FROM stream.dead_letters WHERE consumed_at < ?", [cutoff])
        connection.execute("DELETE FROM stream.offsets WHERE updated_at < ?", [cutoff])
        connection.execute("COMMIT")
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    return StreamPruneResult(cutoff, len(events))


# --- Kafka -----------------------------------------------------------------


def ensure_topic(
    bootstrap: str, topic: str, partitions: int = DEFAULT_PARTITIONS, timeout: float = 30.0
) -> bool:
    """Create the topic if it does not exist. Returns True if it was created."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=partitions, replication_factor=1)],
        operation_timeout=timeout,
    )
    try:
        futures[topic].result(timeout)
    except KafkaException as error:
        if error.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            return False
        raise
    return True


def partition_key(line: str) -> bytes | None:
    """Events of one repository share a key, so they stay in order in one partition."""
    parsed = parse_line(line)
    return str(parsed.repo_id).encode() if isinstance(parsed, Event) else None


@dataclass(frozen=True)
class ProduceResult:
    messages: int
    seconds: float


class _Sender:
    """Sends lines to one topic and checks at the end that every one arrived."""

    def __init__(self, bootstrap: str, topic: str, source: str) -> None:
        self.topic = topic
        self.sent = 0
        self._failures: list[str] = []
        self._headers: list[tuple[str, str | bytes | None]] = [(SOURCE_HEADER, source.encode())]
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                # Retries cannot create duplicates or reorder a partition.
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 50,
                "compression.type": "lz4",
            }
        )

    def _delivered(self, error: KafkaError | None, _message: Message) -> None:
        if error is not None:
            self._failures.append(str(error))

    def send(self, text: str) -> None:
        while True:
            try:
                self._producer.produce(
                    self.topic,
                    value=text.encode("utf-8"),
                    key=partition_key(text),
                    headers=self._headers,
                    on_delivery=self._delivered,
                )
                break
            except BufferError:
                # The local queue is full: let deliveries drain, then retry.
                self._producer.poll(1.0)
        self._producer.poll(0)
        self.sent += 1

    def finish(self) -> None:
        undelivered = self._producer.flush(120)
        if undelivered or self._failures:
            detail = self._failures[0] if self._failures else "timed out"
            raise RuntimeError(
                f"{undelivered + len(self._failures)} of {self.sent} messages "
                f"not delivered: {detail}"
            )


def produce_file(bootstrap: str, topic: str, path: Path, source: str) -> ProduceResult:
    """Send every non-empty line of a gzipped GH Archive file as one message.

    Lines are sent as they are, valid or not: judging them is the consumer's job.
    """
    started = time.monotonic()
    sender = _Sender(bootstrap, topic, source)
    with gzip.open(path, "rt", encoding="utf-8", errors="replace") as lines:
        for line in lines:
            text = line.rstrip("\n")
            if text.strip():
                sender.send(text)
    sender.finish()
    return ProduceResult(sender.sent, time.monotonic() - started)


def produce_live(
    bootstrap: str,
    topic: str,
    seconds: float,
    source: str = LIVE_SOURCE,
    fetch: Fetch = http_fetch,
    sleep: Callable[[float], None] = time.sleep,
) -> LiveResult:
    """Send GitHub's public events feed to the topic for `seconds`."""
    sender = _Sender(bootstrap, topic, source)
    try:
        return run_live(sender.send, seconds, fetch=fetch, sleep=sleep)
    finally:
        sender.finish()


def _to_stream_message(message: Message) -> StreamMessage:
    source = None
    raw_headers = message.headers() or []
    for name, header in raw_headers.items() if isinstance(raw_headers, dict) else raw_headers:
        if name == SOURCE_HEADER and isinstance(header, bytes):
            source = header.decode("utf-8", errors="replace")
    _kind, milliseconds = message.timestamp()
    topic, partition, offset = message.topic(), message.partition(), message.offset()
    if topic is None or partition is None or offset is None:
        raise RuntimeError("Kafka returned a message without a position")
    return StreamMessage(
        topic=topic,
        partition=partition,
        offset=offset,
        value=message.value(),
        source=source,
        produced_at=datetime.fromtimestamp(milliseconds / 1000, UTC) if milliseconds > 0 else None,
    )


@dataclass
class ConsumeSummary:
    batches: int = 0
    messages: int = 0
    already_applied: int = 0
    events_inserted: int = 0
    duplicates: int = 0
    dead_letters: int = 0
    seconds: float = 0.0
    # Messages still waiting in each assigned partition when the consumer stopped.
    lag: dict[int, int] = field(default_factory=dict)

    def add(self, result: BatchResult) -> None:
        self.batches += 1
        self.messages += result.messages
        self.already_applied += result.already_applied
        self.events_inserted += result.events_inserted
        self.duplicates += result.duplicates
        self.dead_letters += result.dead_letters


def consume(
    connection: duckdb.DuckDBPyConnection,
    bootstrap: str,
    topic: str,
    group: str = DEFAULT_GROUP,
    batch_size: int = 500,
    idle_seconds: float = 10.0,
    max_seconds: float | None = None,
    on_batch: Callable[[BatchResult], None] | None = None,
) -> ConsumeSummary:
    """Read the topic into the warehouse until it has been quiet for `idle_seconds`.

    The position comes from the warehouse. Offsets are also committed to Kafka
    after each batch, but only so that Kafka's own tools can show the lag;
    nothing here reads them back.
    """
    ensure_tables(connection)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    assigned: list[TopicPartition] = []

    def on_assign(client: Consumer, partitions: list[TopicPartition]) -> None:
        positions = stored_offsets(connection, topic)
        for partition in partitions:
            partition.offset = positions.get(partition.partition, OFFSET_BEGINNING)
        client.assign(partitions)
        assigned[:] = partitions

    summary = ConsumeSummary()
    started = time.monotonic()
    started_at = datetime.now(UTC)
    quiet_since: float | None = None
    try:
        consumer.subscribe([topic], on_assign=on_assign)
        while True:
            received = consumer.consume(num_messages=batch_size, timeout=1.0)
            now = time.monotonic()
            batch: list[StreamMessage] = []
            for message in received:
                error = message.error()
                if error is not None:
                    raise KafkaException(error)
                batch.append(_to_stream_message(message))
            if batch:
                result = apply_batch(connection, batch)
                consumer.commit(asynchronous=False)
                summary.add(result)
                if on_batch is not None:
                    on_batch(result)
                quiet_since = now
            elif assigned:
                # The quiet period only starts once partitions are assigned;
                # joining the group can take several seconds on its own.
                quiet_since = quiet_since if quiet_since is not None else now
                if now - quiet_since >= idle_seconds:
                    break
            elif now - started > 60:
                raise RuntimeError("no partitions were assigned within 60 seconds")
            if max_seconds is not None and now - started >= max_seconds:
                break

        positions = stored_offsets(connection, topic)
        for partition in assigned:
            _low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition.partition), timeout=10
            )
            summary.lag[partition.partition] = high - positions.get(partition.partition, 0)
        connection.execute(
            "INSERT INTO stream.consumer_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                topic,
                group,
                started_at,
                datetime.now(UTC),
                summary.batches,
                summary.messages,
                summary.already_applied,
                summary.events_inserted,
                summary.duplicates,
                summary.dead_letters,
                sum(summary.lag.values()),
            ],
        )
    finally:
        consumer.close()
    summary.seconds = time.monotonic() - started
    return summary
