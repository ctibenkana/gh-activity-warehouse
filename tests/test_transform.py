"""End to end: load a small hand-made hour, build the dbt models, check the marts."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ghaw.cli import main
from ghaw.stream import StreamMessage, apply_batch
from ghaw.warehouse import connect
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


def test_streamed_events_reach_the_models_and_the_batch_copy_wins(
    tmp_path: Path, write_hour_file: WriteFile
) -> None:
    database = tmp_path / "w.duckdb"
    arguments = ["--database", str(database)]
    hour_file = write_hour_file(EVENTS)
    assert main(["ingest", "--hour", "2026-11-25-15", "--file", str(hour_file), *arguments]) == 0

    def streamed(offset: int, event: dict[str, Any]) -> StreamMessage:
        produced = datetime(2026, 11, 25, 16, 0, tzinfo=UTC)
        value = json.dumps(event).encode()
        return StreamMessage("github.events.live.7", 0, offset, value, "github-api", produced)

    db = connect(str(database))
    apply_batch(
        db,
        [
            # Also in the batch hour above.
            streamed(0, EVENTS[0]),
            # Only the stream has these two: one from the loaded hour, one from a later hour.
            streamed(
                1, make_event("90", created_at=at("15:20:00"), repo={"id": 30, "name": "x/y"})
            ),
            streamed(
                2,
                make_event(
                    "91",
                    type="PullRequestEvent",
                    payload={"action": "merged"},
                    created_at=at("16:20:00"),
                    actor={"id": 12, "login": "dependabot[bot]"},
                ),
            ),
        ],
    )
    db.execute(
        "INSERT INTO stream.consumer_runs VALUES ('github.events.live.7', 'g', "
        "now(), now(), 1, 3, 0, 3, 0, 0, 0)"
    )
    db.close()

    assert main(["transform", "--project-dir", str(PROJECT_DIR), *arguments]) == 0

    result = duckdb.connect(str(database), read_only=True)
    try:
        flags = result.execute(
            "SELECT event_id, is_in_batch, is_hour_in_batch, is_bot_actor, is_pull_request_merged "
            "FROM marts.fact_stream_events ORDER BY event_id"
        ).fetchall()
        unified = result.execute(
            "SELECT arrived_by, count(*) FROM marts.events_unified GROUP BY 1 ORDER BY 1"
        ).fetchall()
        fact = result.execute("SELECT count(*) FROM marts.fact_events").fetchone()
        session = result.execute(
            "SELECT is_live_session, messages, events_stored FROM marts.stream_sessions"
        ).fetchall()
    finally:
        result.close()

    assert flags == [
        ("1", True, True, False, False),
        ("90", False, True, False, False),
        # The same rules as the batch path: a bot, and a merge.
        ("91", False, False, True, True),
    ]
    # Seven usable batch events, plus the two that only the stream has.
    assert unified == [("batch", 7), ("stream", 2)]
    # The batch fact table is not changed by the stream.
    assert fact == (7,)
    assert session == [(True, 3, 3)]
