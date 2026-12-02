"""The raw layer in DuckDB, and the repeat-safe load of one hour into it."""

from __future__ import annotations

import json
import tempfile
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from ghaw.drift import DriftFinding, DriftTracker
from ghaw.hours import ArchiveHour
from ghaw.parse import Event, read_hour_file
from ghaw.stream import ensure_tables as ensure_stream_tables

_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.events (
    event_id     VARCHAR NOT NULL,
    event_type   VARCHAR NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    actor_id     BIGINT NOT NULL,
    actor_login  VARCHAR,
    repo_id      BIGINT NOT NULL,
    repo_name    VARCHAR NOT NULL,
    org_id       BIGINT,
    org_login    VARCHAR,
    is_public    BOOLEAN,
    payload      JSON NOT NULL,
    source_hour  TIMESTAMPTZ NOT NULL,
    run_id       VARCHAR NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.quarantine (
    source_hour  TIMESTAMPTZ NOT NULL,
    line_number  BIGINT NOT NULL,
    reason       VARCHAR NOT NULL,
    raw_line     VARCHAR NOT NULL,
    run_id       VARCHAR NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.load_log (
    source_hour      TIMESTAMPTZ NOT NULL,
    run_id           VARCHAR NOT NULL,
    file_bytes       BIGINT NOT NULL,
    lines_read       BIGINT NOT NULL,
    events_loaded    BIGINT NOT NULL,
    lines_quarantined BIGINT NOT NULL,
    duplicates_dropped BIGINT NOT NULL,
    loaded_at        TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.schema_drift (
    source_hour      TIMESTAMPTZ NOT NULL,
    kind             VARCHAR NOT NULL,
    event_type       VARCHAR,
    field            VARCHAR,
    occurrences      BIGINT NOT NULL,
    example_event_id VARCHAR NOT NULL,
    run_id           VARCHAR NOT NULL,
    loaded_at        TIMESTAMPTZ NOT NULL
);
"""

_HOUR_TABLES = ("raw.events", "raw.quarantine", "raw.schema_drift", "raw.load_log")


@dataclass(frozen=True)
class LoadResult:
    hour: ArchiveHour
    run_id: str
    file_bytes: int
    lines_read: int
    events_loaded: int
    lines_quarantined: int
    duplicates_dropped: int
    drift: tuple[DriftFinding, ...] = ()

    @property
    def reconciles(self) -> bool:
        """Every line read is accounted for: loaded, quarantined or a duplicate."""
        accounted = self.events_loaded + self.lines_quarantined + self.duplicates_dropped
        return self.lines_read == accounted


def connect(database: str) -> duckdb.DuckDBPyConnection:
    """Open the warehouse and make sure the raw tables exist.

    `database` is a file path, ":memory:", or a MotherDuck name such as "md:ghaw".
    """
    if not database.startswith(("md:", ":memory:")):
        Path(database).parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(database)
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute(_SCHEMA)
    # The models read the stream tables as sources, so they must exist even in
    # a warehouse that has never had a streaming session.
    ensure_stream_tables(connection)
    return connection


def _event_row(event: Event) -> dict[str, object]:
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
        # Stored as text here and cast to JSON in the warehouse, so the payload
        # keeps whatever shape GitHub sent instead of a guessed structure.
        "payload": json.dumps(event.payload, separators=(",", ":")),
    }


def load_hour(connection: duckdb.DuckDBPyConnection, hour: ArchiveHour, path: Path) -> LoadResult:
    """Replace everything the warehouse holds for `hour` with the contents of `path`.

    Runs in one transaction: delete the hour, insert the hour, record drift and the load.
    Loading the same hour twice therefore leaves the same rows, never twice as many,
    and a failure part-way leaves the previous state untouched.
    """
    run_id = uuid.uuid4().hex
    loaded_at = datetime.now(UTC)
    lines_read = duplicates = 0
    seen_ids: set[str] = set()
    rejected_rows: list[dict[str, object]] = []
    drift = DriftTracker()

    with tempfile.TemporaryDirectory(prefix="ghaw-") as scratch:
        events_file = Path(scratch) / "events.ndjson"
        events_loaded = 0
        with events_file.open("w", encoding="utf-8") as out:
            for item in read_hour_file(path):
                lines_read += 1
                if isinstance(item, Event):
                    if item.event_id in seen_ids:
                        duplicates += 1
                        continue
                    seen_ids.add(item.event_id)
                    drift.observe(item)
                    out.write(json.dumps(_event_row(item)) + "\n")
                    events_loaded += 1
                else:
                    rejected_rows.append(
                        {
                            "line_number": item.line_number,
                            "reason": item.reason,
                            "raw_line": item.raw_line,
                        }
                    )

        result = LoadResult(
            hour=hour,
            run_id=run_id,
            file_bytes=path.stat().st_size,
            lines_read=lines_read,
            events_loaded=events_loaded,
            lines_quarantined=len(rejected_rows),
            duplicates_dropped=duplicates,
            drift=tuple(drift.findings),
        )

        connection.execute("BEGIN")
        try:
            for table in _HOUR_TABLES:
                connection.execute(f"DELETE FROM {table} WHERE source_hour = ?", [hour.start])  # noqa: S608
            if events_loaded:
                connection.execute(
                    """
                    INSERT INTO raw.events
                    SELECT event_id, event_type, created_at, actor_id, actor_login,
                           repo_id, repo_name, org_id, org_login, is_public,
                           CAST(payload AS JSON), ?, ?, ?
                    FROM read_json(?, format = 'newline_delimited', columns = {
                        event_id: 'VARCHAR', event_type: 'VARCHAR', created_at: 'TIMESTAMPTZ',
                        actor_id: 'BIGINT', actor_login: 'VARCHAR', repo_id: 'BIGINT',
                        repo_name: 'VARCHAR', org_id: 'BIGINT', org_login: 'VARCHAR',
                        is_public: 'BOOLEAN', payload: 'VARCHAR'
                    })
                    """,
                    [hour.start, run_id, loaded_at, str(events_file)],
                )
            if rejected_rows:
                connection.executemany(
                    "INSERT INTO raw.quarantine VALUES (?, ?, ?, ?, ?, ?)",
                    [
                        [
                            hour.start,
                            row["line_number"],
                            row["reason"],
                            row["raw_line"],
                            run_id,
                            loaded_at,
                        ]
                        for row in rejected_rows
                    ],
                )
            if result.drift:
                connection.executemany(
                    "INSERT INTO raw.schema_drift VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        [
                            hour.start,
                            finding.kind,
                            finding.event_type,
                            finding.field,
                            finding.occurrences,
                            finding.example_event_id,
                            run_id,
                            loaded_at,
                        ]
                        for finding in result.drift
                    ],
                )
            connection.execute(
                "INSERT INTO raw.load_log VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    hour.start,
                    run_id,
                    result.file_bytes,
                    result.lines_read,
                    result.events_loaded,
                    result.lines_quarantined,
                    result.duplicates_dropped,
                    loaded_at,
                ],
            )
            stored = connection.execute(
                "SELECT count(*) FROM raw.events WHERE source_hour = ?", [hour.start]
            ).fetchone()
            if stored is None or stored[0] != events_loaded:
                raise RuntimeError(
                    f"{hour}: wrote {events_loaded} events but the warehouse holds "
                    f"{stored[0] if stored else 'none'}"
                )
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise
    return result


def loaded_hours(connection: duckdb.DuckDBPyConnection) -> set[ArchiveHour]:
    """Hours that have a completed load on record."""
    rows = connection.execute(
        "SELECT DISTINCT strftime(source_hour AT TIME ZONE 'UTC', '%Y-%m-%d-%H') FROM raw.load_log"
    ).fetchall()
    return {ArchiveHour.parse(row[0]) for row in rows}


@dataclass(frozen=True)
class PruneResult:
    cutoff: datetime | None
    events_deleted: int
    quarantine_deleted: int
    reason: str = ""


def prune_raw(connection: duckdb.DuckDBPyConnection, keep_days: int) -> PruneResult:
    """Delete raw events and quarantined lines older than `keep_days`.

    "Older" is measured from the newest loaded hour, not from the clock, so a
    warehouse that has not been updated for a month does not lose its raw data.

    Raw rows are only deleted once the models hold them: nothing is pruned
    unless intermediate.int_events exists and covers the hours to be deleted.
    The load log and the drift records are kept in full.
    """
    if keep_days < 1:
        raise ValueError("keep_days must be at least 1")
    has_history = connection.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = 'intermediate' AND table_name = 'int_events'"
    ).fetchone()
    if not has_history or not has_history[0]:
        return PruneResult(None, 0, 0, "int_events does not exist yet; run the models first")

    row = connection.execute(
        "SELECT max(source_hour) - to_days(?) FROM raw.load_log", [keep_days]
    ).fetchone()
    cutoff = row[0] if row else None
    if cutoff is None:
        return PruneResult(None, 0, 0, "nothing has been loaded")

    # Every event about to be deleted must already be in int_events.
    unmodelled = connection.execute(
        """
        SELECT count(*) FROM (
            SELECT DISTINCT event_id FROM raw.events WHERE source_hour < ?
        ) AS old_events
        WHERE event_id NOT IN (SELECT event_id FROM intermediate.int_events)
        """,
        [cutoff],
    ).fetchone()
    if unmodelled and unmodelled[0]:
        return PruneResult(
            None,
            0,
            0,
            f"{unmodelled[0]} old events are not in int_events; run the models first",
        )

    connection.execute("BEGIN")
    try:
        events = connection.execute(
            "DELETE FROM raw.events WHERE source_hour < ? RETURNING 1", [cutoff]
        ).fetchall()
        quarantined = connection.execute(
            "DELETE FROM raw.quarantine WHERE source_hour < ? RETURNING 1", [cutoff]
        ).fetchall()
        connection.execute("COMMIT")
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    connection.execute("CHECKPOINT")
    return PruneResult(cutoff, len(events), len(quarantined))
