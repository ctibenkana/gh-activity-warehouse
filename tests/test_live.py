"""Polling the live feed, with a scripted feed instead of GitHub."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from ghaw.cli import main
from ghaw.live import FeedError, Response, poll, run_live
from ghaw.site import publish
from ghaw.stream import LIVE_SOURCE, StreamMessage, apply_batch, ensure_tables, prune_stream
from ghaw.warehouse import connect
from tests.conftest import make_event

PROJECT_DIR = Path(__file__).resolve().parent.parent / "transform"


def page(events: list[dict[str, Any]], etag: str = "v1", status: int = 200) -> Response:
    return Response(status, {"etag": etag, "x-poll-interval": "60"}, json.dumps(events).encode())


class Feed:
    """Answers each poll's first page from a script; later pages are empty."""

    def __init__(self, *answers: Response | Exception) -> None:
        self.answers = list(answers)
        self.requests: list[tuple[str, Mapping[str, str]]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> Response:
        self.requests.append((url, headers))
        if "page=1" not in url:
            return page([])
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def event(event_id: str, second: int) -> dict[str, Any]:
    return make_event(event_id, created_at=f"2026-12-01T10:00:{second:02d}Z")


def run(feed: Feed, seconds: float) -> tuple[list[str], Any]:
    sent: list[str] = []
    clock = Clock()
    result = run_live(
        lambda text: sent.append(json.loads(text)["id"]),
        seconds,
        fetch=feed,
        clock=clock,
        sleep=clock.sleep,
    )
    return sent, result


def test_new_events_are_sent_once_and_oldest_first() -> None:
    feed = Feed(
        page([event("2", 2), event("1", 1)], etag="a"),
        page([event("3", 3), event("2", 2)], etag="b"),
    )

    sent, result = run(feed, seconds=100)

    assert sent == ["1", "2", "3"]
    assert (result.polls, result.events_received, result.already_sent) == (2, 4, 1)
    assert result.events_sent == 3


def test_the_second_poll_is_conditional_and_an_unchanged_feed_sends_nothing() -> None:
    feed = Feed(page([event("1", 1)], etag="a"), Response(304, {"x-poll-interval": "60"}, b""))

    sent, result = run(feed, seconds=100)

    assert sent == ["1"]
    assert result.unchanged_polls == 1
    first_pages = [headers for url, headers in feed.requests if "page=1" in url]
    assert first_pages == [{}, {"If-None-Match": "a"}]


def test_a_poll_that_fails_is_skipped_and_the_next_one_carries_on() -> None:
    feed = Feed(OSError("network"), page([], status=502), page([event("1", 1)]))

    sent, result = run(feed, seconds=160)

    assert sent == ["1"]
    assert (result.polls, result.failed_polls) == (3, 2)


def test_a_refusal_stops_the_session() -> None:
    with pytest.raises(FeedError, match="403"):
        run(Feed(page([], status=403)), seconds=100)


def test_a_full_page_is_followed_by_the_next_page() -> None:
    full = [event(str(number), 1) for number in range(100)]
    requested: list[str] = []

    def fetch(url: str, _headers: Mapping[str, str]) -> Response:
        requested.append(url.rsplit("=", 1)[1])
        return page(full if url.endswith("page=1") else [event("x", 2)])

    result = poll(fetch, etag=None)

    assert requested == ["1", "2"]
    assert len(result.events) == 101


def message(offset: int, event_id: str, source: str = LIVE_SOURCE, **fields: Any) -> StreamMessage:
    value = json.dumps(make_event(event_id, **fields)).encode()
    produced = datetime(2026, 12, 1, 10, 5, tzinfo=UTC)
    return StreamMessage("github.events.live.1", 0, offset, value, source, produced)


def test_old_streamed_events_are_pruned_and_recent_ones_kept(tmp_path: Path) -> None:
    db = connect(":memory:")
    ensure_tables(db)
    apply_batch(db, [message(0, "1"), message(1, "2")])
    db.execute(
        "UPDATE stream.events SET consumed_at = consumed_at - INTERVAL 9 DAY WHERE event_id = '1'"
    )

    result = prune_stream(db, keep_days=7)

    assert result.events_deleted == 1
    assert db.execute("SELECT event_id FROM stream.events").fetchall() == [("2",)]
    db.close()


def test_the_quality_page_shows_streaming_sessions_once_the_models_have_them(
    tmp_path: Path,
) -> None:
    database = str(tmp_path / "w.duckdb")
    out = tmp_path / "site"
    publish_now = datetime(2026, 12, 1, 12, tzinfo=UTC)
    arguments = ["--database", database, "--project-dir", str(PROJECT_DIR)]
    connect(database).close()
    assert main(["transform", *arguments]) == 0
    publish(database, out, dbt_run_results=None, now=publish_now)
    assert "Streaming sessions" not in (out / "quality.html").read_text()

    db = connect(database)
    apply_batch(db, [message(0, "1"), message(1, "2"), message(2, "2")])
    db.execute(
        "INSERT INTO stream.consumer_runs VALUES ('github.events.live.1', 'g', "
        "now(), now(), 1, 3, 0, 2, 1, 0, 0)"
    )
    db.close()
    assert main(["transform", *arguments]) == 0
    publish(database, out, dbt_run_results=None, now=publish_now)

    html = (out / "quality.html").read_text()
    assert "Streaming sessions" in html
    assert "cannot be compared" in html
