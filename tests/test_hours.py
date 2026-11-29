from __future__ import annotations

from datetime import UTC, datetime

import pytest

from ghaw.hours import ArchiveHour


def test_parses_and_names_without_zero_padding() -> None:
    hour = ArchiveHour.parse("2026-11-25-3")
    assert hour.start == datetime(2026, 11, 25, 3, tzinfo=UTC)
    assert hour.name == "2026-11-25-3"
    assert ArchiveHour.parse("2026-11-25-03").name == "2026-11-25-3"


@pytest.mark.parametrize("text", ["2026-11-25", "2026-11-25-24", "2026-13-01-0", "yesterday", ""])
def test_rejects_what_is_not_an_hour(text: str) -> None:
    with pytest.raises(ValueError, match=r".+"):
        ArchiveHour.parse(text)
