from __future__ import annotations

import gzip
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest


def make_event(event_id: str = "1", **overrides: Any) -> dict[str, Any]:
    event: dict[str, Any] = {
        "id": event_id,
        "type": "WatchEvent",
        "actor": {"id": 10, "login": "octocat"},
        "repo": {"id": 20, "name": "octocat/hello-world"},
        "payload": {"action": "started"},
        "public": True,
        "created_at": "2026-11-25T15:00:08Z",
    }
    event.update(overrides)
    return event


@pytest.fixture
def write_hour_file(tmp_path: Path) -> Callable[[list[Any]], Path]:
    """Write lines (dicts become JSON, strings are written as they are) to a .json.gz."""

    def write(lines: list[Any]) -> Path:
        path = tmp_path / "hour.json.gz"
        with gzip.open(path, "wt", encoding="utf-8") as out:
            for line in lines:
                out.write((line if isinstance(line, str) else json.dumps(line)) + "\n")
        return path

    return write
