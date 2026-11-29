from __future__ import annotations

import json
from typing import Any

import pytest

from ghaw.parse import Event, parse_line
from tests.conftest import make_event


def test_accepts_a_normal_event() -> None:
    event = parse_line(json.dumps(make_event("42", org={"id": 7, "login": "github"})))
    assert isinstance(event, Event)
    assert event.event_id == "42"
    assert event.repo_name == "octocat/hello-world"
    assert (event.org_id, event.org_login) == (7, "github")
    assert event.created_at.utcoffset() is not None


def test_event_without_org_is_accepted() -> None:
    event = parse_line(json.dumps(make_event()))
    assert isinstance(event, Event)
    assert event.org_id is None


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ("{not json", "invalid_json"),
        ("[1, 2]", "not_an_object"),
        (json.dumps(make_event(id=None)), "missing_id"),
        (json.dumps(make_event(id=123)), "missing_id"),
        (json.dumps(make_event(type="")), "missing_type"),
        (json.dumps(make_event(created_at=None)), "missing_created_at"),
        (json.dumps(make_event(created_at="last tuesday")), "invalid_created_at"),
        (json.dumps(make_event(created_at="2026-11-25T15:00:08")), "invalid_created_at"),
        (json.dumps(make_event(actor={"login": "ghost"})), "missing_actor"),
        (json.dumps(make_event(actor={"id": True})), "missing_actor"),
        (json.dumps(make_event(repo={"id": 20})), "missing_repo"),
        (json.dumps(make_event(payload="oops")), "missing_payload"),
    ],
)
def test_rejects_with_a_reason(line: str, reason: str) -> None:
    assert parse_line(line) == reason


def test_unknown_event_types_are_accepted_for_now() -> None:
    record: dict[str, Any] = make_event(type="SomethingNewEvent", payload={"x": {"y": [1, 2]}})
    event = parse_line(json.dumps(record))
    assert isinstance(event, Event)
    assert event.payload == {"x": {"y": [1, 2]}}
