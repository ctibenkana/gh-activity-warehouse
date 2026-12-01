"""Poll GitHub's public events feed and hand new events to a sender.

The feed (https://api.github.com/events) returns a window of recently published
public events, at most 300 over three pages. It is not a complete record:
between two polls more events pass than the window holds, and a poll can
repeat events an earlier one returned. So this module remembers the ids it has
sent and sends each event once, and what it produces is a sample of public
activity.

"Recently published" is not "recent". On 1 December 2026 one page held events
from five minutes to two days old, with a median of several hours.

Nothing here knows about Kafka. `run_live` takes a function that fetches a page
and a function that sends one event, so the loop can be tested with neither.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

EVENTS_URL = "https://api.github.com/events"
DEFAULT_POLL_SECONDS = 60.0
MAX_PAGES = 3
_REMEMBERED_IDS = 5_000
_USER_AGENT = "gh-activity-warehouse"


@dataclass(frozen=True)
class Response:
    status: int
    headers: Mapping[str, str]
    body: bytes


# Fetches one URL with the given request headers.
Fetch = Callable[[str, Mapping[str, str]], Response]


class FeedError(Exception):
    """The feed answered in a way that polling again will not fix."""


def http_fetch(url: str, headers: Mapping[str, str]) -> Response:
    """Fetch with the standard library. A token in $GITHUB_TOKEN raises the rate limit."""
    if not url.startswith("https://"):
        raise ValueError(f"url must be https: {url!r}")
    request_headers = {
        "User-Agent": _USER_AGENT,
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        **headers,
    }
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        request_headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, headers=request_headers)  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            return Response(
                response.status,
                {k.lower(): v for k, v in response.headers.items()},
                response.read(),
            )
    except urllib.error.HTTPError as error:
        return Response(error.code, {k.lower(): v for k, v in error.headers.items()}, b"")


@dataclass(frozen=True)
class Poll:
    events: list[dict[str, Any]]
    etag: str | None
    poll_seconds: float
    not_modified: bool = False


def poll(fetch: Fetch, etag: str | None, pages: int = MAX_PAGES) -> Poll:
    """Read the feed once. With an unchanged `etag` GitHub answers 304 and sends nothing."""
    events: list[dict[str, Any]] = []
    new_etag = etag
    poll_seconds = DEFAULT_POLL_SECONDS
    for page in range(1, pages + 1):
        conditional = {"If-None-Match": etag} if page == 1 and etag else {}
        response = fetch(f"{EVENTS_URL}?per_page=100&page={page}", conditional)
        if page == 1:
            interval = response.headers.get("x-poll-interval", "")
            poll_seconds = float(interval) if interval.isdigit() else DEFAULT_POLL_SECONDS
            if response.status == 304:
                return Poll([], etag, poll_seconds, not_modified=True)
            new_etag = response.headers.get("etag", etag)
        if response.status in (401, 403, 429):
            raise FeedError(f"GitHub refused the request (HTTP {response.status}); rate limited?")
        if response.status != 200:
            raise OSError(f"GitHub answered HTTP {response.status}")
        records = json.loads(response.body)
        if not isinstance(records, list):
            raise FeedError("the feed did not return a list")
        events.extend(record for record in records if isinstance(record, dict))
        if len(records) < 100:
            break
    return Poll(events, new_etag, poll_seconds)


@dataclass
class LiveResult:
    polls: int = 0
    unchanged_polls: int = 0
    failed_polls: int = 0
    events_received: int = 0
    already_sent: int = 0
    events_sent: int = 0
    seconds: float = 0.0


def run_live(
    send: Callable[[str], None],
    seconds: float,
    *,
    fetch: Fetch = http_fetch,
    pages: int = MAX_PAGES,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> LiveResult:
    """Poll for `seconds`, sending each new event once, oldest first.

    A poll that fails for a passing reason (network, a 5xx answer) is counted
    and skipped; the next poll returns the same window, so little is lost.
    """
    result = LiveResult()
    started = clock()
    etag: str | None = None
    remembered: OrderedDict[str, None] = OrderedDict()
    while True:
        wait = DEFAULT_POLL_SECONDS
        result.polls += 1
        try:
            answer = poll(fetch, etag, pages)
        except (OSError, json.JSONDecodeError):
            result.failed_polls += 1
        else:
            etag, wait = answer.etag, answer.poll_seconds
            if answer.not_modified:
                result.unchanged_polls += 1
            result.events_received += len(answer.events)
            # The feed lists the newest first. Sending the oldest first keeps
            # one repository's events in the order they happened.
            for record in sorted(
                answer.events, key=lambda r: (str(r.get("created_at")), str(r.get("id")))
            ):
                event_id = str(record.get("id"))
                if event_id in remembered:
                    result.already_sent += 1
                    continue
                remembered[event_id] = None
                if len(remembered) > _REMEMBERED_IDS:
                    remembered.popitem(last=False)
                send(json.dumps(record, separators=(",", ":")))
                result.events_sent += 1
        remaining = seconds - (clock() - started)
        if remaining <= wait:
            break
        sleep(wait)
    result.seconds = clock() - started
    return result
