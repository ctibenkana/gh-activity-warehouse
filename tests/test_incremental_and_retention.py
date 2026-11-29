"""History must survive: incremental models, reloaded hours, and pruning raw data."""

from __future__ import annotations

import gzip
import http.server
import json
import threading
import urllib.request
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ghaw.alert import build_message, send_discord
from ghaw.cli import main
from ghaw.quality import FAIL, PASS, WARN, CheckResult
from tests.conftest import make_event

PROJECT_DIR = Path(__file__).resolve().parent.parent / "transform"


class Warehouse:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.database = directory / "w.duckdb"

    def load(self, hour: str, events: list[Any]) -> None:
        path = self.directory / f"{hour}.json.gz"
        with gzip.open(path, "wt", encoding="utf-8") as out:
            for event in events:
                out.write((event if isinstance(event, str) else json.dumps(event)) + "\n")
        code = main(
            ["ingest", "--hour", hour, "--file", str(path), "--database", str(self.database)]
        )
        assert code == 0

    def transform(self, *extra: str) -> int:
        return main(
            [
                "transform",
                "--project-dir",
                str(PROJECT_DIR),
                "--database",
                str(self.database),
                *extra,
            ]
        )

    def prune(self, keep_days: int) -> None:
        code = main(["prune", "--keep-days", str(keep_days), "--database", str(self.database)])
        assert code == 0

    def rows(self, query: str) -> list[tuple[Any, ...]]:
        with duckdb.connect(str(self.database), read_only=True) as connection:
            return connection.execute(query).fetchall()

    def ids(self, table: str) -> list[str]:
        return [row[0] for row in self.rows(f"SELECT event_id FROM {table} ORDER BY 1")]  # noqa: S608


@pytest.fixture
def warehouse(tmp_path: Path) -> Warehouse:
    return Warehouse(tmp_path)


def event(event_id: str, day: int, hour: int = 10, **overrides: Any) -> dict[str, Any]:
    return make_event(event_id, created_at=f"2026-11-{day:02d}T{hour:02d}:05:00Z", **overrides)


def test_each_run_adds_only_new_hours_and_keeps_the_rest(warehouse: Warehouse) -> None:
    warehouse.load("2026-11-01-10", [event("1", 1), event("2", 1)])
    assert warehouse.transform() == 0
    first_load = warehouse.rows("SELECT max(raw_loaded_at_utc) FROM intermediate.int_events")

    warehouse.load("2026-11-02-10", [event("3", 2)])
    assert warehouse.transform() == 0

    assert warehouse.ids("intermediate.int_events") == ["1", "2", "3"]
    assert warehouse.ids("marts.fact_events") == ["1", "2", "3"]
    # The first hour's rows were not rewritten by the second run.
    untouched = warehouse.rows(
        "SELECT max(raw_loaded_at_utc) FROM intermediate.int_events WHERE event_id IN ('1', '2')"
    )
    assert untouched == first_load


def test_a_reloaded_hour_replaces_its_earlier_version_however_old(warehouse: Warehouse) -> None:
    warehouse.load("2026-11-01-10", [event("1", 1), event("2", 1)])
    warehouse.load("2026-11-20-10", [event("9", 20)])
    assert warehouse.transform() == 0

    # A corrected file for the old hour: event 2 is gone, event 5 is new.
    warehouse.load("2026-11-01-10", [event("1", 1), event("5", 1)])
    assert warehouse.transform() == 0

    assert warehouse.ids("intermediate.int_events") == ["1", "5", "9"]
    assert warehouse.ids("marts.fact_events") == ["1", "5", "9"]


def test_an_event_published_in_two_hours_is_kept_once(warehouse: Warehouse) -> None:
    warehouse.load("2026-11-01-10", [event("1", 1)])
    assert warehouse.transform() == 0
    warehouse.load("2026-11-01-11", [event("1", 1), event("2", 1, hour=11)])
    assert warehouse.transform() == 0

    rows = warehouse.rows(
        "SELECT event_id, hour(source_hour_utc) FROM intermediate.int_events ORDER BY 1"
    )
    assert rows == [("1", 10), ("2", 11)]


def test_history_survives_pruning_the_raw_layer(warehouse: Warehouse) -> None:
    old = event("1", 1, repo={"id": 20, "name": "ada/old-name"})
    warehouse.load("2026-11-01-10", [old, "{broken"])
    warehouse.load("2026-11-20-10", [event("2", 20, repo={"id": 20, "name": "ada/new-name"})])
    assert warehouse.transform() == 0

    warehouse.prune(keep_days=14)

    assert warehouse.ids("raw.events") == ["2"]  # the old hour's raw rows are gone
    assert warehouse.rows("SELECT count(*) FROM raw.quarantine") == [(0,)]
    assert warehouse.rows("SELECT count(*) FROM raw.load_log") == [(2,)]  # the log is kept

    # The models still build and pass their tests, and nothing has been lost.
    warehouse.load("2026-11-21-10", [event("3", 21, repo={"id": 30, "name": "bob/other"})])
    assert warehouse.transform() == 0
    assert warehouse.ids("marts.fact_events") == ["1", "2", "3"]
    names = warehouse.rows(
        "SELECT repo_name, is_current FROM marts.dim_repository WHERE repo_id = 20 ORDER BY 1"
    )
    assert names == [("ada/new-name", True), ("ada/old-name", False)]


def test_prune_refuses_until_the_models_hold_the_data(
    warehouse: Warehouse, capsys: pytest.CaptureFixture[str]
) -> None:
    warehouse.load("2026-11-01-10", [event("1", 1)])
    warehouse.load("2026-11-20-10", [event("2", 20)])

    warehouse.prune(keep_days=14)  # models never ran
    assert "nothing pruned: int_events does not exist yet" in capsys.readouterr().out
    assert warehouse.ids("raw.events") == ["1", "2"]

    assert warehouse.transform() == 0
    warehouse.load("2026-11-02-10", [event("7", 2)])  # loaded but not yet modelled
    warehouse.prune(keep_days=14)
    assert "1 old events are not in int_events" in capsys.readouterr().out
    assert warehouse.ids("raw.events") == ["1", "2", "7"]


def test_reprocess_all_applies_a_rule_change_to_the_raw_data_still_kept(
    warehouse: Warehouse,
) -> None:
    warehouse.load("2026-11-01-10", [event("1", 1, actor={"id": 5, "login": "newbot"})])
    assert warehouse.transform() == 0
    assert warehouse.rows("SELECT is_bot_actor FROM intermediate.int_events") == [(False,)]

    # The rule changes (here: the list of known bots), then everything kept is reprocessed.
    with duckdb.connect(str(warehouse.database)) as connection:
        connection.execute("UPDATE raw.events SET actor_login = 'newbot[bot]'")
    assert warehouse.transform() == 0
    assert warehouse.rows("SELECT is_bot_actor FROM intermediate.int_events") == [(False,)]
    assert warehouse.transform("--reprocess-all") == 0
    assert warehouse.rows("SELECT is_bot_actor FROM intermediate.int_events") == [(True,)]


def check(status: str, name: str = "Volume") -> CheckResult:
    return CheckResult(name, status, "detail text")


def test_alert_message_only_when_something_needs_a_look() -> None:
    assert build_message([check(PASS)], run_failed=False, run_url=None) is None

    warning = build_message([check(PASS), check(WARN)], run_failed=False, run_url="https://x/1")
    assert warning is not None
    assert warning.splitlines() == [
        "gh-activity-warehouse: data-quality warning",
        "- WARNING Volume: detail text",
        "Run: https://x/1",
    ]

    failed = build_message([check(FAIL, "Reconciliation")], run_failed=False, run_url=None)
    assert failed is not None
    assert "a data-quality check FAILED" in failed

    run_failed = build_message([check(PASS)], run_failed=True, run_url=None)
    assert run_failed is not None
    assert "the daily run FAILED" in run_failed
    assert "a pipeline step failed" in run_failed


def test_send_discord_posts_json_and_rejects_plain_http(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[dict[str, Any]] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers["Content-Length"])
            received.append(json.loads(self.rfile.read(length)))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *arguments: Any) -> None:
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(ValueError, match="https"):
            send_discord(f"http://127.0.0.1:{server.server_port}/hook", "hello")
        # Point the https-only sender at the local test server.
        real = urllib.request.Request

        def to_local(url: str, **keywords: Any) -> Any:
            return real(f"http://127.0.0.1:{server.server_port}/hook", **keywords)

        monkeypatch.setattr(urllib.request, "Request", to_local)
        send_discord("https://discord.example/hook", "hello")
    finally:
        server.shutdown()
    assert received == [{"content": "hello"}]
