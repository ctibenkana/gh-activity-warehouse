"""The unit of work is one UTC hour, named the way GH Archive names its files."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

_HOUR_PATTERN = re.compile(r"^(\d{4})-(\d{2})-(\d{2})-(\d{1,2})$")


@dataclass(frozen=True, order=True)
class ArchiveHour:
    """One UTC hour of GitHub events, e.g. 2026-11-25-15."""

    start: datetime

    @classmethod
    def parse(cls, text: str) -> ArchiveHour:
        match = _HOUR_PATTERN.match(text.strip())
        if match is None:
            raise ValueError(f"not an archive hour (expected YYYY-MM-DD-H, UTC): {text!r}")
        year, month, day, hour = (int(part) for part in match.groups())
        return cls(datetime(year, month, day, hour, tzinfo=UTC))

    @property
    def name(self) -> str:
        # GH Archive does not zero-pad the hour: 2026-11-25-3, not 2026-11-25-03.
        return f"{self.start:%Y-%m-%d}-{self.start.hour}"

    def __str__(self) -> str:
        return self.name


def hours_between(first: ArchiveHour, last: ArchiveHour) -> Iterator[ArchiveHour]:
    """Every hour from `first` to `last`, both included."""
    if last < first:
        raise ValueError(f"range ends before it starts: {first} to {last}")
    current = first.start
    while current <= last.start:
        yield ArchiveHour(current)
        current += timedelta(hours=1)
