"""Checks on the warehouse itself: is the data fresh, complete and accounted for?

Each check returns a status and a sentence a person can act on. The same results
feed the published data-quality page and the alerts.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

PASS = "pass"  # noqa: S105 (a status label, not a password)
WARN = "warn"
FAIL = "fail"

# The daily run loads a day a few hours after it ends, so the newest hour is
# normally between 3 and 27 hours old.
FRESHNESS_WARN_HOURS = 30
FRESHNESS_FAIL_HOURS = 54
COMPLETENESS_DAYS = 7
QUARANTINE_WARN_SHARE = 0.001
VOLUME_BASELINE_DAYS = 7
VOLUME_WARN_CHANGE = 0.5


@dataclass(frozen=True)
class CheckResult:
    name: str
    status: str
    detail: str


def _one(connection: duckdb.DuckDBPyConnection, query: str, *parameters: object) -> tuple:  # type: ignore[type-arg]
    row = connection.execute(query, list(parameters)).fetchone()
    assert row is not None
    return row


def check_freshness(connection: duckdb.DuckDBPyConnection, now: datetime) -> CheckResult:
    (latest,) = _one(connection, "SELECT epoch(max(source_hour)) FROM raw.load_log")
    if latest is None:
        return CheckResult("Freshness", FAIL, "No hours have been loaded.")
    newest = datetime.fromtimestamp(latest, UTC)
    age = (now - newest) / timedelta(hours=1)
    detail = f"Newest loaded hour is {newest:%Y-%m-%d %H}:00 UTC, {age:.0f} hours old."
    if age > FRESHNESS_FAIL_HOURS:
        return CheckResult("Freshness", FAIL, detail)
    if age > FRESHNESS_WARN_HOURS:
        return CheckResult("Freshness", WARN, detail)
    return CheckResult("Freshness", PASS, detail)


def check_completeness(connection: duckdb.DuckDBPyConnection) -> CheckResult:
    """No hour missing between the first and last loaded hour of the recent window."""
    expected, loaded = _one(
        connection,
        f"""
        WITH bounds AS (
            SELECT max(source_hour) AS last_hour,
                   greatest(min(source_hour),
                            max(source_hour) - INTERVAL {COMPLETENESS_DAYS} DAY) AS first_hour
            FROM raw.load_log
        )
        SELECT CAST(date_diff('hour', first_hour, last_hour) + 1 AS BIGINT),
               (SELECT count(DISTINCT source_hour) FROM raw.load_log, bounds
                WHERE source_hour BETWEEN first_hour AND last_hour)
        FROM bounds
        """,  # noqa: S608 (the interpolated value is a module constant)
    )
    if expected is None:
        return CheckResult("Completeness", FAIL, "No hours have been loaded.")
    missing = expected - loaded
    detail = f"{loaded} of {expected} hours present in the last {COMPLETENESS_DAYS} days loaded."
    if missing:
        return CheckResult("Completeness", WARN, f"{detail} {missing} missing.")
    return CheckResult("Completeness", PASS, detail)


def check_reconciliation(connection: duckdb.DuckDBPyConnection) -> CheckResult:
    hours, broken = _one(
        connection,
        """
        SELECT count(*),
               count(*) FILTER (
                   WHERE lines_read <> events_loaded + lines_quarantined + duplicates_dropped)
        FROM raw.load_log
        """,
    )
    if broken:
        return CheckResult(
            "Reconciliation", FAIL, f"{broken} of {hours} hours have lines not accounted for."
        )
    return CheckResult(
        "Reconciliation",
        PASS,
        f"In all {hours} hours, lines read = loaded + quarantined + duplicates.",
    )


def check_quarantine(connection: duckdb.DuckDBPyConnection) -> CheckResult:
    lines, quarantined = _one(
        connection,
        "SELECT coalesce(sum(lines_read), 0), coalesce(sum(lines_quarantined), 0) "
        "FROM raw.load_log",
    )
    share = quarantined / lines if lines else 0.0
    detail = f"{quarantined:,} of {lines:,} lines quarantined ({share:.3%})."
    if share > QUARANTINE_WARN_SHARE:
        return CheckResult("Quarantine rate", WARN, detail)
    return CheckResult("Quarantine rate", PASS, detail)


def check_drift(connection: duckdb.DuckDBPyConnection) -> CheckResult:
    (findings,) = _one(
        connection,
        "SELECT count(*) FROM (SELECT DISTINCT kind, event_type, field FROM raw.schema_drift)",
    )
    if findings:
        return CheckResult(
            "Schema drift",
            WARN,
            f"{findings} new event types or fields since the baseline. Review and accept them.",
        )
    return CheckResult("Schema drift", PASS, "No event types or fields beyond the baseline.")


def check_volume(connection: duckdb.DuckDBPyConnection) -> CheckResult:
    """Compare the newest complete day with the median of the days before it."""
    days = connection.execute(
        """
        SELECT CAST(CAST(source_hour AT TIME ZONE 'UTC' AS DATE) AS VARCHAR) AS day,
               sum(events_loaded)
        FROM raw.load_log
        GROUP BY 1 HAVING count(*) = 24
        ORDER BY 1 DESC LIMIT ?
        """,
        [VOLUME_BASELINE_DAYS + 1],
    ).fetchall()
    if len(days) < 2:
        return CheckResult(
            "Volume", PASS, "Not enough complete days yet to compare volumes (needs two)."
        )
    (latest_day, latest), earlier = days[0], sorted(count for _, count in days[1:])
    median = earlier[len(earlier) // 2]
    change = (latest - median) / median if median else 0.0
    detail = (
        f"{latest_day}: {latest:,} events, {change:+.0%} against the median "
        f"of the {len(earlier)} complete days before ({median:,})."
    )
    if abs(change) > VOLUME_WARN_CHANGE:
        return CheckResult("Volume", WARN, detail)
    return CheckResult("Volume", PASS, detail)


def check_dbt(run_results: Path | None) -> CheckResult:
    """Read dbt's own record of the last build."""
    if run_results is None or not run_results.exists():
        return CheckResult("Model tests", WARN, "No dbt results were found for this run.")
    results = json.loads(run_results.read_text(encoding="utf-8")).get("results", [])
    bad = [r for r in results if r.get("status") in {"error", "fail", "runtime error"}]
    warned = [r for r in results if r.get("status") == "warn"]
    skipped = [r for r in results if r.get("status") == "skipped"]
    if bad:
        names = ", ".join(str(r.get("unique_id", "?")).split(".")[-1] for r in bad[:3])
        return CheckResult(
            "Model tests",
            FAIL,
            f"{len(bad)} of {len(results)} dbt steps failed ({names}); {len(skipped)} skipped.",
        )
    if warned:
        return CheckResult(
            "Model tests", WARN, f"{len(results)} dbt steps ran, {len(warned)} with warnings."
        )
    return CheckResult("Model tests", PASS, f"All {len(results)} dbt models and tests passed.")


def run_checks(
    connection: duckdb.DuckDBPyConnection,
    *,
    now: datetime | None = None,
    dbt_run_results: Path | None = None,
) -> list[CheckResult]:
    moment = now or datetime.now(UTC)
    return [
        check_freshness(connection, moment),
        check_completeness(connection),
        check_reconciliation(connection),
        check_quarantine(connection),
        check_drift(connection),
        check_volume(connection),
        check_dbt(dbt_run_results),
    ]


def overall(results: list[CheckResult]) -> str:
    statuses = {result.status for result in results}
    return FAIL if FAIL in statuses else WARN if WARN in statuses else PASS
