"""Print a Markdown summary of the two results and fail if their totals differ."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def main(out: str, day: str, hours: str, download_seconds: str) -> int:
    results = []
    for engine in ("duckdb", "spark"):
        path = Path(out) / f"result-{engine}.json"
        if path.exists():
            results.append(json.loads(path.read_text()))
    if not results:
        print("No results were produced.")
        return 1
    first = results[0]
    print(f"### Benchmark: {day}, {hours} hours\n")
    print(
        f"{first['files']} files, {first['compressed_gb']} GB compressed, "
        f"{first['totals']['events']:,} distinct events, "
        f"{first['totals']['rows']:,} repository-days out. "
        f"Download took {download_seconds} s.\n"
    )
    print("| Engine | Seconds | Events per second | Cores | Memory setting |")
    print("|---|---|---|---|---|")
    for result in results:
        print(
            f"| {result['engine']} | {result['seconds']} | {result['events_per_second']:,} "
            f"| {result['cores']} | {result['memory']} |"
        )
    print("\n```json")
    print(json.dumps(results))
    print("```")
    if len(results) == 2 and results[0]["totals"] != results[1]["totals"]:
        print("\n**The two engines disagree.**")
        return 1
    if len(results) == 2:
        print("\nBoth engines produced identical totals for every measure.")
    return 0 if len(results) == 2 else 1


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:5]))
