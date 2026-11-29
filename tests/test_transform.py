"""End to end: load a small hand-made hour, build the dbt models, check the marts."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ghaw.cli import main
from tests.conftest import make_event

PROJECT_DIR = Path(__file__).resolve().parent.parent / "transform"
WriteFile = Callable[[list[Any]], Path]


def at(time: str) -> str:
    return f"2026-11-25T{time}Z"


EVENTS = [
    # ada/app gets two stars, a fork, an opened and a merged pull request, then is renamed.
    make_event("1", created_at=at("15:00:00"), repo={"id": 20, "name": "ada/app"}),
    make_event(
        "2",
        created_at=at("15:01:00"),
        repo={"id": 20, "name": "ada/app"},
        actor={"id": 11, "login": "grace"},
    ),
    make_event(
        "3",
        type="ForkEvent",
        payload={"action": "forked", "forkee": {"id": 99}},
        created_at=at("15:02:00"),
        repo={"id": 20, "name": "ada/app"},
    ),
    make_event(
        "4",
        type="PullRequestEvent",
        payload={"action": "opened", "number": 1, "pull_request": {}},
        created_at=at("15:03:00"),
        repo={"id": 20, "name": "ada/app"},
        actor={"id": 12, "login": "dependabot[bot]"},
    ),
    make_event(
        "5",
        type="PullRequestEvent",
        payload={"action": "merged", "number": 1, "pull_request": {}},
        created_at=at("15:04:00"),
        repo={"id": 20, "name": "ada/app"},
    ),
    make_event("6", created_at=at("15:30:00"), repo={"id": 20, "name": "ada/app-renamed"}),
    # A second repository with one star.
    make_event("7", created_at=at("15:10:00"), repo={"id": 21, "name": "bob/tool"}),
    # Not usable: goes to quarantine and must not reach the marts.
    make_event("8", repo={}),
]


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory: pytest.TempPathFactory) -> Path:
    import gzip
    import json

    directory = tmp_path_factory.mktemp("warehouse")
    hour_file = directory / "hour.json.gz"
    with gzip.open(hour_file, "wt", encoding="utf-8") as out:
        for event in EVENTS:
            out.write(json.dumps(event) + "\n")
    database = directory / "w.duckdb"

    arguments = ["--database", str(database)]
    assert main(["ingest", "--hour", "2026-11-25-15", "--file", str(hour_file), *arguments]) == 0
    assert main(["transform", "--project-dir", str(PROJECT_DIR), *arguments]) == 0, (
        "dbt build failed; run `uv run ghaw transform` to see why"
    )
    return database


def rows(database: Path, query: str) -> list[tuple[Any, ...]]:
    with duckdb.connect(str(database), read_only=True) as connection:
        return connection.execute(query).fetchall()


def test_fact_holds_every_usable_event_once(warehouse: Path) -> None:
    assert rows(warehouse, "SELECT count(*), count(DISTINCT event_id) FROM marts.fact_events") == [
        (7, 7)
    ]


def test_rename_creates_a_second_version_and_facts_keep_the_name_of_their_time(
    warehouse: Path,
) -> None:
    versions = rows(
        warehouse,
        "SELECT repo_name, version_number, is_current FROM marts.dim_repository "
        "WHERE repo_id = 20 ORDER BY version_number",
    )
    assert versions == [("ada/app", 1, False), ("ada/app-renamed", 2, True)]

    names = rows(
        warehouse,
        "SELECT f.event_id, r.repo_name FROM marts.fact_events f "
        "JOIN marts.dim_repository r USING (repository_key) "
        "WHERE f.event_id IN ('5', '6') ORDER BY 1",
    )
    assert names == [("5", "ada/app"), ("6", "ada/app-renamed")]


def test_daily_activity_counts(warehouse: Path) -> None:
    activity = rows(
        warehouse,
        "SELECT repo_id, events, actors, human_actors, stars, forks, "
        "pull_requests_opened, pull_requests_merged FROM marts.repo_daily_activity ORDER BY 1",
    )
    assert activity == [(20, 6, 3, 2, 3, 1, 1, 1), (21, 1, 1, 1, 1, 0, 0, 0)]


def test_trending_uses_the_current_name_and_ranks_by_stars(warehouse: Path) -> None:
    trending = rows(
        warehouse,
        "SELECT star_rank, repo_name, stars, stars_previous_week, "
        "CAST(week_start AS VARCHAR) FROM marts.trending_repositories ORDER BY 1",
    )
    assert trending == [
        (1, "ada/app-renamed", 3, 0, "2026-11-23"),
        (2, "bob/tool", 1, 0, "2026-11-23"),
    ]


def test_bot_accounts_are_flagged(warehouse: Path) -> None:
    bots = rows(warehouse, "SELECT actor_login FROM marts.dim_actor WHERE is_bot")
    assert bots == [("dependabot[bot]",)]
