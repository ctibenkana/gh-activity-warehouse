"""Notice when the source starts sending something the baseline has not seen.

Drift here means additions: a new event type, a new top-level field, or a new
payload field for a known event type. Such events are still loaded, because the
raw layer keeps what the source sent; the drift is recorded beside them so it is
seen on the run where it first happens instead of months later in a broken model.
"""

from __future__ import annotations

from dataclasses import dataclass

from ghaw import known_schema
from ghaw.parse import Event

NEW_EVENT_TYPE = "new_event_type"
NEW_TOP_LEVEL_FIELD = "new_top_level_field"
NEW_PAYLOAD_FIELD = "new_payload_field"


@dataclass
class DriftFinding:
    kind: str
    event_type: str | None
    field: str | None
    occurrences: int
    example_event_id: str


class DriftTracker:
    """Collects findings over one file; one finding per distinct (kind, type, field)."""

    def __init__(
        self,
        top_level_fields: frozenset[str] = known_schema.TOP_LEVEL_FIELDS,
        payload_fields: dict[str, frozenset[str]] | None = None,
    ) -> None:
        self._top_level_fields = top_level_fields
        self._payload_fields = (
            known_schema.PAYLOAD_FIELDS if payload_fields is None else payload_fields
        )
        self._findings: dict[tuple[str, str | None, str | None], DriftFinding] = {}

    def _record(self, kind: str, event_type: str | None, field: str | None, event: Event) -> None:
        key = (kind, event_type, field)
        finding = self._findings.get(key)
        if finding is None:
            self._findings[key] = DriftFinding(kind, event_type, field, 1, event.event_id)
        else:
            finding.occurrences += 1

    def observe(self, event: Event) -> None:
        for field in event.fields - self._top_level_fields:
            self._record(NEW_TOP_LEVEL_FIELD, None, field, event)
        known_payload = self._payload_fields.get(event.event_type)
        if known_payload is None:
            # The payload of an unknown type is all new; one finding says so.
            self._record(NEW_EVENT_TYPE, event.event_type, None, event)
            return
        for field in event.payload.keys() - known_payload:
            self._record(NEW_PAYLOAD_FIELD, event.event_type, field, event)

    @property
    def findings(self) -> list[DriftFinding]:
        return sorted(
            self._findings.values(),
            key=lambda f: (f.kind, f.event_type or "", f.field or ""),
        )
