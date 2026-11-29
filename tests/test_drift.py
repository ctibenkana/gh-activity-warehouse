from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ghaw.drift import NEW_EVENT_TYPE, NEW_PAYLOAD_FIELD, NEW_TOP_LEVEL_FIELD, DriftTracker
from ghaw.hours import ArchiveHour
from ghaw.parse import Event, parse_line
from ghaw.warehouse import connect, load_hour
from tests.conftest import make_event

HOUR = ArchiveHour.parse("2026-11-25-15")
WriteFile = Callable[[list[Any]], Path]


def event(**overrides: Any) -> Event:
    parsed = parse_line(json.dumps(make_event(**overrides)))
    assert isinstance(parsed, Event)
    return parsed


def test_known_events_produce_no_findings() -> None:
    tracker = DriftTracker()
    tracker.observe(event())
    tracker.observe(event(event_id="2", org={"id": 1, "login": "github"}))
    assert tracker.findings == []


def test_new_event_type_is_one_finding_however_many_fields_it_has() -> None:
    tracker = DriftTracker()
    tracker.observe(event(event_id="1", type="SponsorshipEvent", payload={"a": 1, "b": 2}))
    tracker.observe(event(event_id="2", type="SponsorshipEvent", payload={"c": 3}))

    [finding] = tracker.findings
    assert (finding.kind, finding.event_type, finding.field) == (
        NEW_EVENT_TYPE,
        "SponsorshipEvent",
        None,
    )
    assert (finding.occurrences, finding.example_event_id) == (2, "1")


def test_new_fields_are_reported_per_field() -> None:
    tracker = DriftTracker()
    tracker.observe(event(event_id="1", payload={"action": "started", "source": "mobile"}))
    tracker.observe(event(event_id="2", payload={"action": "started", "source": "web"}))
    tracker.observe(event(event_id="3", trace_id="abc"))

    found = {(f.kind, f.event_type, f.field): f.occurrences for f in tracker.findings}
    assert found == {
        (NEW_PAYLOAD_FIELD, "WatchEvent", "source"): 2,
        (NEW_TOP_LEVEL_FIELD, None, "trace_id"): 1,
    }


def test_drifting_events_are_loaded_and_the_drift_is_stored(write_hour_file: WriteFile) -> None:
    db = connect(":memory:")
    path = write_hour_file(
        [
            make_event("1"),
            make_event("2", type="SponsorshipEvent", payload={"tier": "gold"}),
            make_event("3", payload={"action": "started", "source": "mobile"}),
        ]
    )
    result = load_hour(db, HOUR, path)

    assert result.events_loaded == 3  # drift is recorded, never a reason to drop an event
    assert result.reconciles
    stored = db.execute(
        "SELECT kind, event_type, field, occurrences, example_event_id "
        "FROM raw.schema_drift ORDER BY 1"
    ).fetchall()
    assert stored == [
        (NEW_EVENT_TYPE, "SponsorshipEvent", None, 1, "2"),
        (NEW_PAYLOAD_FIELD, "WatchEvent", "source", 1, "3"),
    ]

    # Reloading the hour replaces its drift rows as well.
    load_hour(db, HOUR, write_hour_file([make_event("1")]))
    assert db.execute("SELECT count(*) FROM raw.schema_drift").fetchone() == (0,)
    db.close()
