"""Command line for the warehouse: ingest, backfill, transform, status."""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
import time
from pathlib import Path

import duckdb

from ghaw import stream
from ghaw.alert import build_message, send_discord
from ghaw.hours import ArchiveHour, hours_between
from ghaw.live import FeedError
from ghaw.quality import FAIL, run_checks
from ghaw.site import publish
from ghaw.source import HourNotPublishedError, download_hour
from ghaw.transform import DEFAULT_PROJECT_DIR, run_dbt
from ghaw.warehouse import LoadResult, connect, load_hour, loaded_hours, prune_raw

DEFAULT_DATABASE = "data/warehouse.duckdb"
DEFAULT_MAX_HOURS = 31 * 24


def _download_and_load(connection: duckdb.DuckDBPyConnection, hour: ArchiveHour) -> LoadResult:
    with tempfile.TemporaryDirectory(prefix="ghaw-download-") as scratch:
        return load_hour(connection, hour, download_hour(hour, Path(scratch)))


def _print_drift(result: LoadResult) -> None:
    for finding in result.drift:
        subject = ".".join(part for part in (finding.event_type, finding.field) if part)
        print(f"  drift: {finding.kind} {subject} ({finding.occurrences} events)")


def _ingest(arguments: argparse.Namespace) -> int:
    hour = ArchiveHour.parse(arguments.hour)
    started = time.monotonic()
    connection = connect(arguments.database)
    try:
        if arguments.file is not None:
            result = load_hour(connection, hour, Path(arguments.file))
        else:
            result = _download_and_load(connection, hour)
    except HourNotPublishedError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    finally:
        connection.close()
    seconds = time.monotonic() - started

    print(f"hour                {result.hour}")
    print(f"file size           {result.file_bytes / 1_048_576:.1f} MB")
    print(f"lines read          {result.lines_read}")
    print(f"events loaded       {result.events_loaded}")
    print(f"lines quarantined   {result.lines_quarantined}")
    print(f"duplicates dropped  {result.duplicates_dropped}")
    print(f"drift findings      {len(result.drift)}")
    print(f"reconciles          {'yes' if result.reconciles else 'NO'}")
    print(f"seconds             {seconds:.1f}")
    _print_drift(result)
    return 0 if result.reconciles else 1


def _backfill(arguments: argparse.Namespace) -> int:
    hours = list(
        hours_between(ArchiveHour.parse(arguments.first), ArchiveHour.parse(arguments.last))
    )
    if len(hours) > arguments.max_hours:
        print(
            f"error: {len(hours)} hours requested, more than --max-hours {arguments.max_hours}",
            file=sys.stderr,
        )
        return 2

    connection = connect(arguments.database)
    counts = {"loaded": 0, "skipped": 0, "not published": 0, "failed": 0}
    events = 0
    started = time.monotonic()
    try:
        already = loaded_hours(connection) if arguments.only_missing else set()
        for hour in hours:
            if hour in already:
                counts["skipped"] += 1
                continue
            try:
                result = _download_and_load(connection, hour)
            except HourNotPublishedError:
                counts["not published"] += 1
                print(f"{hour.name:<14} not published")
                continue
            except Exception as error:
                # One bad hour must not stop the rest; it is reported and the
                # command exits non-zero so a scheduler sees the failure.
                counts["failed"] += 1
                print(f"{hour.name:<14} FAILED: {type(error).__name__}: {error}")
                continue
            if not result.reconciles:
                counts["failed"] += 1
                print(f"{hour.name:<14} FAILED: counts do not reconcile")
                continue
            counts["loaded"] += 1
            events += result.events_loaded
            print(
                f"{hour.name:<14} loaded {result.events_loaded:>8} events, "
                f"{result.lines_quarantined} quarantined, "
                f"{result.duplicates_dropped} duplicates, {len(result.drift)} drift"
            )
            _print_drift(result)
    finally:
        connection.close()

    summary = ", ".join(f"{count} {label}" for label, count in counts.items())
    print(f"\n{len(hours)} hours: {summary}; {events} events in {time.monotonic() - started:.0f} s")
    return 1 if counts["failed"] else 0


def _status(arguments: argparse.Namespace) -> int:
    if not arguments.database.startswith("md:") and not Path(arguments.database).exists():
        print(f"no warehouse at {arguments.database}")
        return 0
    connection = connect(arguments.database)
    try:
        done = sorted(loaded_hours(connection))
        if not done:
            print("no hours loaded")
            return 0
        totals = connection.execute(
            "SELECT sum(lines_read), sum(events_loaded), sum(lines_quarantined), "
            "sum(duplicates_dropped) FROM raw.load_log"
        ).fetchone()
        assert totals is not None
        gaps = [hour for hour in hours_between(done[0], done[-1]) if hour not in set(done)]
        drift = connection.execute(
            """
            SELECT kind, coalesce(event_type, ''), coalesce(field, ''), count(*), sum(occurrences),
                   strftime(min(source_hour) AT TIME ZONE 'UTC', '%Y-%m-%d-%H')
            FROM raw.schema_drift GROUP BY 1, 2, 3 ORDER BY 6, 1, 2, 3
            """
        ).fetchall()
    finally:
        connection.close()

    print(f"hours loaded        {len(done)} ({done[0]} to {done[-1]})")
    print(f"hours missing       {len(gaps)}")
    for hour in gaps[:20]:
        print(f"  {hour}")
    if len(gaps) > 20:
        print(f"  ... and {len(gaps) - 20} more")
    print(f"lines read          {totals[0]}")
    print(f"events loaded       {totals[1]}")
    print(f"lines quarantined   {totals[2]}")
    print(f"duplicates dropped  {totals[3]}")
    print(f"drift findings      {len(drift)}")
    for kind, event_type, field, hour_count, occurrences, first_seen in drift:
        subject = ".".join(part for part in (event_type, field) if part)
        print(
            f"  {kind} {subject}: {occurrences} events in {hour_count} hours, "
            f"first seen {ArchiveHour.parse(first_seen)}"
        )
    return 0


def _transform(arguments: argparse.Namespace) -> int:
    return run_dbt(
        arguments.database, Path(arguments.project_dir), reprocess_all=arguments.reprocess_all
    )


def _prune(arguments: argparse.Namespace) -> int:
    connection = connect(arguments.database)
    try:
        result = prune_raw(connection, arguments.keep_days)
    finally:
        connection.close()
    if result.cutoff is None:
        print(f"nothing pruned: {result.reason}")
        return 0
    print(
        f"pruned raw data older than {result.cutoff:%Y-%m-%d %H}:00 UTC: "
        f"{result.events_deleted} events, {result.quarantine_deleted} quarantined lines"
    )
    return 0


def _alert(arguments: argparse.Namespace) -> int:
    run_failed = arguments.run_status not in ("", "success")
    checks = []
    if arguments.database.startswith("md:") or Path(arguments.database).exists():
        connection = connect(arguments.database)
        try:
            results_file = Path(arguments.project_dir) / "target" / "run_results.json"
            checks = run_checks(connection, dbt_run_results=results_file)
        finally:
            connection.close()
    message = build_message(checks, run_failed=run_failed, run_url=arguments.run_url)
    if message is None:
        print("nothing to alert about")
        return 0
    print(message)
    webhook = os.environ.get("GHAW_DISCORD_WEBHOOK", "")
    if not webhook:
        print("(GHAW_DISCORD_WEBHOOK is not set, so nothing was sent)")
        return 0
    send_discord(webhook, message)
    print("sent to Discord")
    return 0


def _publish(arguments: argparse.Namespace) -> int:
    if not arguments.database.startswith("md:") and not Path(arguments.database).exists():
        print(f"error: no warehouse at {arguments.database}", file=sys.stderr)
        return 2
    results_file = Path(arguments.project_dir) / "target" / "run_results.json"
    checks = publish(arguments.database, Path(arguments.out), dbt_run_results=results_file)
    for check in checks:
        print(f"{check.status.upper():<5} {check.name}: {check.detail}")
    print(f"wrote {arguments.out}/index.html and {arguments.out}/quality.html")
    # Publishing succeeds even when checks fail: the page exists to show bad news.
    # --strict turns a failed check into a non-zero exit for use as a gate.
    failed = any(check.status == FAIL for check in checks)
    return 1 if arguments.strict and failed else 0


def _stream_source(hour: ArchiveHour) -> str:
    return f"gharchive:{hour}"


def _stream_produce(arguments: argparse.Namespace) -> int:
    hour = ArchiveHour.parse(arguments.hour)
    created = stream.ensure_topic(arguments.bootstrap, arguments.topic, arguments.partitions)
    if created:
        print(f"created topic {arguments.topic} with {arguments.partitions} partitions")
    try:
        with tempfile.TemporaryDirectory(prefix="ghaw-download-") as scratch:
            path = (
                Path(arguments.file)
                if arguments.file is not None
                else download_hour(hour, Path(scratch))
            )
            result = stream.produce_file(
                arguments.bootstrap, arguments.topic, path, _stream_source(hour)
            )
    except HourNotPublishedError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    rate = result.messages / result.seconds if result.seconds else 0.0
    print(f"{hour}: sent {result.messages} messages to {arguments.topic}")
    print(f"  {result.seconds:.1f} s, {rate:,.0f} messages a second")
    return 0


def _stream_produce_live(arguments: argparse.Namespace) -> int:
    stream.ensure_topic(arguments.bootstrap, arguments.topic, arguments.partitions)
    try:
        result = stream.produce_live(arguments.bootstrap, arguments.topic, arguments.seconds)
    except FeedError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    print(f"polls               {result.polls}")
    print(f"  unchanged         {result.unchanged_polls}")
    print(f"  failed            {result.failed_polls}")
    print(f"events received     {result.events_received}")
    print(f"  seen before       {result.already_sent}")
    print(f"messages sent       {result.events_sent}")
    print(f"time                {result.seconds:.0f} s")
    return 0


def _stream_prune(arguments: argparse.Namespace) -> int:
    connection = connect(arguments.database)
    try:
        stream.ensure_tables(connection)
        result = stream.prune_stream(connection, arguments.keep_days)
    finally:
        connection.close()
    if result.cutoff is None:
        print("nothing has been streamed")
    else:
        cutoff = f"{result.cutoff:%Y-%m-%d %H:%M}"
        print(f"deleted {result.events_deleted} streamed events from before {cutoff} UTC")
    return 0


def _stream_consume(arguments: argparse.Namespace) -> int:
    stream.ensure_topic(arguments.bootstrap, arguments.topic, arguments.partitions)
    connection = connect(arguments.database)
    try:
        summary = stream.consume(
            connection,
            arguments.bootstrap,
            arguments.topic,
            group=arguments.group,
            batch_size=arguments.batch_size,
            idle_seconds=arguments.idle_seconds,
            max_seconds=arguments.max_seconds,
        )
    finally:
        connection.close()
    print(f"batches             {summary.batches}")
    print(f"messages read       {summary.messages}")
    print(f"already applied     {summary.already_applied}")
    print(f"events inserted     {summary.events_inserted}")
    print(f"duplicates          {summary.duplicates}")
    print(f"dead letters        {summary.dead_letters}")
    print(f"messages waiting    {sum(summary.lag.values())}")
    print(f"time                {summary.seconds:.1f} s, including the quiet period at the end")
    return 0


def _stream_compare(arguments: argparse.Namespace) -> int:
    hour = ArchiveHour.parse(arguments.hour)
    connection = connect(arguments.database)
    try:
        stream.ensure_tables(connection)
        result = stream.compare_with_batch(connection, _stream_source(hour), hour.start)
    finally:
        connection.close()
    print(f"hour                        {hour}")
    print(f"events from the batch load  {result.batch_events}")
    print(f"events from the stream      {result.stream_events}")
    print(f"in batch, not in stream     {result.missing_from_stream}")
    print(f"in stream, not in batch     {result.missing_from_batch}")
    if result.batch_events == 0:
        print("error: the batch load holds nothing for this hour", file=sys.stderr)
        return 1
    print(f"identical                   {'yes' if result.identical else 'NO'}")
    return 0 if result.identical else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ghaw", description=__doc__)
    database = argparse.ArgumentParser(add_help=False)
    database.add_argument(
        "--database",
        default=os.environ.get("GHAW_DATABASE", DEFAULT_DATABASE),
        help=f"DuckDB file (default: $GHAW_DATABASE or {DEFAULT_DATABASE})",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    ingest = commands.add_parser(
        "ingest", parents=[database], help="load one UTC hour of GitHub events"
    )
    ingest.add_argument(
        "--hour", required=True, help="UTC hour as YYYY-MM-DD-H, e.g. 2026-11-25-15"
    )
    ingest.add_argument("--file", help="load this local .json.gz instead of downloading")
    ingest.set_defaults(run=_ingest)

    backfill = commands.add_parser(
        "backfill", parents=[database], help="load every hour in a range, both ends included"
    )
    backfill.add_argument("--from", dest="first", required=True, help="first hour, YYYY-MM-DD-H")
    backfill.add_argument("--to", dest="last", required=True, help="last hour, YYYY-MM-DD-H")
    backfill.add_argument(
        "--only-missing",
        action="store_true",
        help="skip hours that already have a load on record (default: reload them)",
    )
    backfill.add_argument(
        "--max-hours",
        type=int,
        default=DEFAULT_MAX_HOURS,
        help=f"refuse larger ranges, as a guard against typos (default: {DEFAULT_MAX_HOURS})",
    )
    backfill.set_defaults(run=_backfill)

    transform = commands.add_parser(
        "transform", parents=[database], help="build and test the dbt models on the warehouse"
    )
    transform.add_argument(
        "--project-dir",
        default=DEFAULT_PROJECT_DIR,
        help=f"dbt project directory (default: {DEFAULT_PROJECT_DIR})",
    )
    transform.add_argument(
        "--reprocess-all",
        action="store_true",
        help="rebuild int_events for every hour still in the raw layer, e.g. after a rule change",
    )
    transform.set_defaults(run=_transform)

    prune = commands.add_parser(
        "prune", parents=[database], help="delete raw data older than the retention period"
    )
    prune.add_argument("--keep-days", type=int, default=14, help="days of raw data to keep")
    prune.set_defaults(run=_prune)

    alert = commands.add_parser(
        "alert",
        parents=[database],
        help="send a Discord message if something needs a look",
    )
    alert.add_argument(
        "--run-status", default="", help="status of the surrounding run, e.g. failure"
    )
    alert.add_argument("--run-url", default=None, help="link to the run, included in the message")
    alert.add_argument("--project-dir", default=DEFAULT_PROJECT_DIR, help="dbt project directory")
    alert.set_defaults(run=_alert)

    publish_command = commands.add_parser(
        "publish", parents=[database], help="write the public dashboard and data-quality pages"
    )
    publish_command.add_argument("--out", default="site", help="output directory (default: site)")
    publish_command.add_argument(
        "--project-dir",
        default=DEFAULT_PROJECT_DIR,
        help="dbt project directory, read for the last build's results",
    )
    publish_command.add_argument("--strict", action="store_true", help="exit 1 if any check failed")
    publish_command.set_defaults(run=_publish)

    status = commands.add_parser(
        "status", parents=[database], help="what is loaded, what is missing, what has drifted"
    )
    status.set_defaults(run=_status)

    kafka = argparse.ArgumentParser(add_help=False)
    kafka.add_argument(
        "--bootstrap",
        default=os.environ.get("GHAW_KAFKA_BOOTSTRAP", stream.DEFAULT_BOOTSTRAP),
        help=f"Kafka address (default: $GHAW_KAFKA_BOOTSTRAP or {stream.DEFAULT_BOOTSTRAP})",
    )
    kafka.add_argument("--topic", default=stream.DEFAULT_TOPIC, help="Kafka topic")
    kafka.add_argument(
        "--partitions",
        type=int,
        default=stream.DEFAULT_PARTITIONS,
        help="partitions to create the topic with, if it does not exist",
    )
    stream_parser = commands.add_parser("stream", help="the streaming path, through Kafka")
    stream_commands = stream_parser.add_subparsers(dest="stream_command", required=True)

    produce = stream_commands.add_parser(
        "produce", parents=[kafka], help="send one hour of GitHub events to the topic"
    )
    produce.add_argument("--hour", required=True, help="UTC hour as YYYY-MM-DD-H")
    produce.add_argument("--file", help="send this local .json.gz instead of downloading")
    produce.set_defaults(run=_stream_produce)

    consume = stream_commands.add_parser(
        "consume",
        parents=[database, kafka],
        help="read the topic into the warehouse until it goes quiet",
    )
    consume.add_argument("--group", default=stream.DEFAULT_GROUP, help="consumer group")
    consume.add_argument("--batch-size", type=int, default=500, help="messages per transaction")
    consume.add_argument(
        "--idle-seconds", type=float, default=10.0, help="stop after this long with no messages"
    )
    consume.add_argument(
        "--max-seconds", type=float, default=None, help="stop after this long whatever happens"
    )
    consume.set_defaults(run=_stream_consume)

    produce_live = stream_commands.add_parser(
        "produce-live",
        parents=[kafka],
        help="send GitHub's public events feed to the topic for a while",
    )
    produce_live.add_argument(
        "--seconds", type=float, default=240.0, help="how long to keep polling (default: 240)"
    )
    produce_live.set_defaults(run=_stream_produce_live)

    stream_prune = stream_commands.add_parser(
        "prune", parents=[database], help="delete streamed events older than the retention period"
    )
    stream_prune.add_argument("--keep-days", type=int, default=7, help="days to keep")
    stream_prune.set_defaults(run=_stream_prune)

    compare = stream_commands.add_parser(
        "compare",
        parents=[database],
        help="check that the stream and the batch load hold the same events for an hour",
    )
    compare.add_argument("--hour", required=True, help="UTC hour as YYYY-MM-DD-H")
    compare.set_defaults(run=_stream_compare)

    arguments = parser.parse_args(argv)
    return int(arguments.run(arguments))


if __name__ == "__main__":
    sys.exit(main())
