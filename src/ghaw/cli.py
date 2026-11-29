"""Command line: `ghaw ingest --hour 2026-11-25-15`."""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
import time
from pathlib import Path

from ghaw.hours import ArchiveHour
from ghaw.source import HourNotPublishedError, download_hour
from ghaw.warehouse import connect, load_hour

DEFAULT_DATABASE = "data/warehouse.duckdb"


def _ingest(arguments: argparse.Namespace) -> int:
    hour = ArchiveHour.parse(arguments.hour)
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="ghaw-download-") as scratch:
        if arguments.file is not None:
            path = Path(arguments.file)
        else:
            try:
                path = download_hour(hour, Path(scratch))
            except HourNotPublishedError as error:
                print(f"error: {error}", file=sys.stderr)
                return 2
        connection = connect(arguments.database)
        try:
            result = load_hour(connection, hour, path)
        finally:
            connection.close()
    seconds = time.monotonic() - started

    print(f"hour                {result.hour}")
    print(f"file size           {result.file_bytes / 1_048_576:.1f} MB")
    print(f"lines read          {result.lines_read}")
    print(f"events loaded       {result.events_loaded}")
    print(f"lines quarantined   {result.lines_quarantined}")
    print(f"duplicates dropped  {result.duplicates_dropped}")
    print(f"reconciles          {'yes' if result.reconciles else 'NO'}")
    print(f"seconds             {seconds:.1f}")
    return 0 if result.reconciles else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ghaw", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    ingest = commands.add_parser("ingest", help="load one UTC hour of GitHub events")
    ingest.add_argument(
        "--hour", required=True, help="UTC hour as YYYY-MM-DD-H, e.g. 2026-11-25-15"
    )
    ingest.add_argument("--file", help="load this local .json.gz instead of downloading")
    ingest.add_argument(
        "--database",
        default=os.environ.get("GHAW_DATABASE", DEFAULT_DATABASE),
        help=f"DuckDB file (default: $GHAW_DATABASE or {DEFAULT_DATABASE})",
    )
    ingest.set_defaults(run=_ingest)

    arguments = parser.parse_args(argv)
    return int(arguments.run(arguments))


if __name__ == "__main__":
    sys.exit(main())
