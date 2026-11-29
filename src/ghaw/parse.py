"""Read an hourly file line by line and sort every line into accepted or rejected.

Nothing is dropped silently: each line ends up as exactly one of
accepted event, rejected line (with a reason), or duplicate of an earlier event.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

# Rejected lines are stored for inspection, but a single broken line must not
# be able to fill the warehouse.
MAX_STORED_LINE_CHARS = 20_000


@dataclass(frozen=True)
class Event:
    event_id: str
    event_type: str
    created_at: datetime
    actor_id: int
    actor_login: str | None
    repo_id: int
    repo_name: str
    org_id: int | None
    org_login: str | None
    is_public: bool | None
    payload: dict[str, Any]
    # Names of the record's top-level fields, kept so drift detection can see new ones.
    fields: frozenset[str] = frozenset()


@dataclass(frozen=True)
class RejectedLine:
    line_number: int
    reason: str
    raw_line: str


def _optional_str(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _is_int(value: object) -> bool:
    # bool is a subclass of int in Python; an id of `true` is not an id.
    return isinstance(value, int) and not isinstance(value, bool)


def parse_line(line: str) -> Event | str:
    """Return the event, or the reason the line was rejected."""
    try:
        record = json.loads(line)
    except json.JSONDecodeError:
        return "invalid_json"
    if not isinstance(record, dict):
        return "not_an_object"

    event_id = record.get("id")
    if not isinstance(event_id, str) or not event_id:
        return "missing_id"
    event_type = record.get("type")
    if not isinstance(event_type, str) or not event_type:
        return "missing_type"

    created_raw = record.get("created_at")
    if not isinstance(created_raw, str):
        return "missing_created_at"
    try:
        created_at = datetime.fromisoformat(created_raw)
    except ValueError:
        return "invalid_created_at"
    if created_at.tzinfo is None:
        return "invalid_created_at"

    actor = record.get("actor")
    if not isinstance(actor, dict) or not _is_int(actor.get("id")):
        return "missing_actor"
    repo = record.get("repo")
    if not isinstance(repo, dict) or not _is_int(repo.get("id")):
        return "missing_repo"
    repo_name = repo.get("name")
    if not isinstance(repo_name, str) or not repo_name:
        return "missing_repo"

    payload = record.get("payload")
    if not isinstance(payload, dict):
        return "missing_payload"

    org = record.get("org")
    org_id = org.get("id") if isinstance(org, dict) and _is_int(org.get("id")) else None
    is_public = record.get("public")

    return Event(
        event_id=event_id,
        event_type=event_type,
        created_at=created_at,
        actor_id=actor["id"],
        actor_login=_optional_str(actor.get("login")),
        repo_id=repo["id"],
        repo_name=repo_name,
        org_id=org_id,
        org_login=_optional_str(org.get("login")) if isinstance(org, dict) else None,
        is_public=is_public if isinstance(is_public, bool) else None,
        payload=payload,
        fields=frozenset(key for key in record if isinstance(key, str)),
    )


def read_hour_file(path: Path) -> Iterator[Event | RejectedLine]:
    """Yield one result per non-empty line of a gzipped GH Archive file."""
    with gzip.open(path, "rt", encoding="utf-8", errors="replace") as lines:
        for line_number, line in enumerate(lines, start=1):
            text = line.rstrip("\n")
            if not text.strip():
                continue
            parsed = parse_line(text)
            if isinstance(parsed, Event):
                yield parsed
            else:
                yield RejectedLine(line_number, parsed, text[:MAX_STORED_LINE_CHARS])
