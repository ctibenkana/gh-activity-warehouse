from __future__ import annotations

import gzip
import json
from pathlib import Path

import duckdb
import pytest

from ghaw import cli
from ghaw.hours import ArchiveHour, hours_between
from ghaw.source import HourNotPublishedError
from tests.conftest import make_event


def test_hours_between_crosses_midnight_and_includes_both_ends() -> None:
    names = [
        h.name
        for h in hours_between(
            ArchiveHour.parse("2026-11-25-22"), ArchiveHour.parse("2026-11-26-1")
        )
    ]
    assert names == ["2026-11-25-22", "2026-11-25-23", "2026-11-26-0", "2026-11-26-1"]
    with pytest.raises(ValueError, match="ends before"):
        list(hours_between(ArchiveHour.parse("2026-11-26-1"), ArchiveHour.parse("2026-11-25-22")))


@pytest.fixture
def fake_archive(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    """Stand in for GH Archive: hour name -> list of events, or an exception to raise."""
    archive: dict[str, object] = {}
    downloads: list[str] = []

    def download(hour: ArchiveHour, directory: Path) -> Path:
        downloads.append(hour.name)
        content = archive.get(hour.name)
        if content is None:
            raise HourNotPublishedError(f"GH Archive has no file for {hour}")
        if isinstance(content, Exception):
            raise content
        assert isinstance(content, list)
        path = directory / f"{hour.name}.json.gz"
        with gzip.open(path, "wt", encoding="utf-8") as out:
            for record in content:
                out.write(json.dumps(record) + "\n")
        return path

    monkeypatch.setattr(cli, "download_hour", download)
    archive["__downloads__"] = downloads
    return archive


def run(database: Path, *arguments: str) -> int:
    return cli.main([*arguments, "--database", str(database)])


def test_backfill_loads_the_range_and_reports_gaps(
    tmp_path: Path, fake_archive: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "w.duckdb"
    fake_archive["2026-11-25-22"] = [make_event("1"), make_event("2")]
    # 23:00 was never published
    fake_archive["2026-11-26-0"] = [make_event("3")]

    code = run(database, "backfill", "--from", "2026-11-25-22", "--to", "2026-11-26-0")

    assert code == 0  # an unpublished hour is reported, not a failure
    output = capsys.readouterr().out
    assert "2026-11-25-23  not published" in output
    assert "3 hours: 2 loaded, 0 skipped, 1 not published, 0 failed; 3 events" in output

    assert run(database, "status") == 0
    status = capsys.readouterr().out
    assert "hours loaded        2 (2026-11-25-22 to 2026-11-26-0)" in status
    assert "hours missing       1\n  2026-11-25-23" in status
    assert "events loaded       3" in status


def test_one_failing_hour_does_not_stop_the_rest(
    tmp_path: Path, fake_archive: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "w.duckdb"
    fake_archive["2026-11-25-1"] = [make_event("1")]
    fake_archive["2026-11-25-2"] = RuntimeError("connection reset")
    fake_archive["2026-11-25-3"] = [make_event("3")]

    code = run(database, "backfill", "--from", "2026-11-25-1", "--to", "2026-11-25-3")

    assert code == 1
    output = capsys.readouterr().out
    assert "2026-11-25-2   FAILED: RuntimeError: connection reset" in output
    assert "2 loaded, 0 skipped, 0 not published, 1 failed" in output
    with duckdb.connect(str(database), read_only=True) as check:
        assert check.execute("SELECT count(*) FROM raw.events").fetchone() == (2,)


def test_only_missing_skips_loaded_hours_and_default_reloads_them(
    tmp_path: Path, fake_archive: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "w.duckdb"
    downloads = fake_archive["__downloads__"]
    assert isinstance(downloads, list)
    fake_archive["2026-11-25-1"] = [make_event("1")]
    run(database, "backfill", "--from", "2026-11-25-1", "--to", "2026-11-25-1")

    fake_archive["2026-11-25-2"] = [make_event("2")]
    downloads.clear()
    run(database, "backfill", "--from", "2026-11-25-1", "--to", "2026-11-25-2", "--only-missing")
    assert downloads == ["2026-11-25-2"]
    assert "1 loaded, 1 skipped" in capsys.readouterr().out

    downloads.clear()
    run(database, "backfill", "--from", "2026-11-25-1", "--to", "2026-11-25-2")
    assert downloads == ["2026-11-25-1", "2026-11-25-2"]
    with duckdb.connect(str(database), read_only=True) as check:
        assert check.execute("SELECT count(*) FROM raw.events").fetchone() == (2,)
        assert check.execute("SELECT count(*) FROM raw.load_log").fetchone() == (2,)


def test_refuses_a_range_larger_than_the_guard(
    tmp_path: Path, fake_archive: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    code = run(
        tmp_path / "w.duckdb",
        "backfill", "--from", "2025-01-01-0", "--to", "2026-01-01-0", "--max-hours", "100",
    )  # fmt: skip
    assert code == 2
    assert "more than --max-hours 100" in capsys.readouterr().err
    assert fake_archive["__downloads__"] == []
