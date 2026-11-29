"""One aggregation, two engines: repository activity per day from raw GH Archive files.

    uv run python aggregate.py --engine spark  --data DIR --out DIR
    uv run python aggregate.py --engine duckdb --data DIR --out DIR

Both engines read the same gzipped JSON files, remove duplicate events by ID,
and produce one row per repository per day with the same counts as the
pipeline's repo_daily_activity model. Each prints a JSON result and writes its
output as Parquet, so the two can be compared.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

METRICS = [
    "events",
    "actors",
    "stars",
    "forks",
    "pushes",
    "pull_requests_opened",
    "pull_requests_merged",
    "issues_opened",
    "comments",
    "releases",
]
COMMENT_TYPES = ("IssueCommentEvent", "PullRequestReviewCommentEvent", "CommitCommentEvent")


def run_spark(files: list[str], out: Path, cores: int, memory: str) -> dict[str, object]:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("ghaw-benchmark")
        .config("spark.driver.memory", memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cores * 4))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # Only the fields the aggregation needs. An explicit schema also saves the
    # extra pass over the data that schema inference would make.
    schema = T.StructType(
        [
            T.StructField("id", T.StringType()),
            T.StructField("type", T.StringType()),
            T.StructField("created_at", T.TimestampType()),
            T.StructField("actor", T.StructType([T.StructField("id", T.LongType())])),
            T.StructField(
                "repo",
                T.StructType(
                    [T.StructField("id", T.LongType()), T.StructField("name", T.StringType())]
                ),
            ),
            T.StructField(
                "payload",
                T.StructType(
                    [
                        T.StructField("action", T.StringType()),
                        T.StructField(
                            "pull_request", T.StructType([T.StructField("merged", T.BooleanType())])
                        ),
                    ]
                ),
            ),
        ]
    )
    started = time.monotonic()
    raw = spark.read.schema(schema).json(files)
    events = (
        raw.where(F.col("id").isNotNull() & F.col("repo.id").isNotNull())
        .select(
            "id",
            "type",
            F.to_date("created_at").alias("date_key"),
            F.col("actor.id").alias("actor_id"),
            F.col("repo.id").alias("repo_id"),
            F.col("payload.action").alias("action"),
            F.coalesce(F.col("payload.pull_request.merged"), F.lit(False)).alias("merged"),
        )
        .dropDuplicates(["id"])
    )
    is_pr = F.col("type") == "PullRequestEvent"
    merged = is_pr & (
        (F.col("action") == "merged") | ((F.col("action") == "closed") & F.col("merged"))
    )

    def count_if(condition):  # type: ignore[no-untyped-def]
        return F.sum(F.when(condition, 1).otherwise(0))

    daily = events.groupBy("repo_id", "date_key").agg(
        F.count("*").alias("events"),
        F.countDistinct("actor_id").alias("actors"),
        count_if(F.col("type") == "WatchEvent").alias("stars"),
        count_if(F.col("type") == "ForkEvent").alias("forks"),
        count_if(F.col("type") == "PushEvent").alias("pushes"),
        count_if(is_pr & (F.col("action") == "opened")).alias("pull_requests_opened"),
        count_if(merged).alias("pull_requests_merged"),
        count_if((F.col("type") == "IssuesEvent") & (F.col("action") == "opened")).alias(
            "issues_opened"
        ),
        count_if(F.col("type").isin(*COMMENT_TYPES)).alias("comments"),
        count_if(F.col("type") == "ReleaseEvent").alias("releases"),
    )
    target = str(out / "spark")
    daily.write.mode("overwrite").parquet(target)
    seconds = time.monotonic() - started

    written = spark.read.parquet(target)
    totals = written.agg(F.count("*").alias("rows"), *[F.sum(m).alias(m) for m in METRICS]).first()
    assert totals is not None
    result = {"rows": totals["rows"], **{m: totals[m] for m in METRICS}}
    version = spark.version
    spark.stop()
    return {"engine": f"Spark {version}", "seconds": round(seconds, 1), "totals": result}


def run_duckdb(files: list[str], out: Path, cores: int, memory: str) -> dict[str, object]:
    import duckdb

    connection = duckdb.connect()
    connection.execute(f"SET threads = {int(cores)}")
    connection.execute(f"SET memory_limit = '{memory.upper().replace('G', 'GB')}'")
    connection.execute(f"SET temp_directory = '{out / 'duckdb-temp'}'")
    connection.execute("SET TimeZone = 'UTC'")
    target = out / "duckdb"
    target.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    connection.execute(
        f"""
        COPY (
            WITH events AS (
                SELECT DISTINCT ON (id)
                    id, type, CAST(created_at AS DATE) AS date_key, actor.id AS actor_id,
                    repo.id AS repo_id, payload.action AS action,
                    coalesce(payload.pull_request.merged, false) AS merged
                FROM read_json(?, format = 'newline_delimited', columns = {{
                    id: 'VARCHAR', type: 'VARCHAR', created_at: 'TIMESTAMP',
                    actor: 'STRUCT(id BIGINT)', repo: 'STRUCT(id BIGINT, name VARCHAR)',
                    payload: 'STRUCT(action VARCHAR, pull_request STRUCT(merged BOOLEAN))'
                }})
                WHERE id IS NOT NULL AND repo.id IS NOT NULL
            )
            SELECT
                repo_id, date_key,
                count(*) AS events,
                count(DISTINCT actor_id) AS actors,
                count(*) FILTER (WHERE type = 'WatchEvent') AS stars,
                count(*) FILTER (WHERE type = 'ForkEvent') AS forks,
                count(*) FILTER (WHERE type = 'PushEvent') AS pushes,
                count(*) FILTER (WHERE type = 'PullRequestEvent' AND action = 'opened')
                    AS pull_requests_opened,
                count(*) FILTER (WHERE type = 'PullRequestEvent'
                    AND (action = 'merged' OR (action = 'closed' AND merged)))
                    AS pull_requests_merged,
                count(*) FILTER (WHERE type = 'IssuesEvent' AND action = 'opened') AS issues_opened,
                count(*) FILTER (WHERE type IN {COMMENT_TYPES}) AS comments,
                count(*) FILTER (WHERE type = 'ReleaseEvent') AS releases
            FROM events GROUP BY repo_id, date_key
        ) TO '{target / "daily.parquet"}' (FORMAT parquet)
        """,
        [files],
    )
    seconds = time.monotonic() - started
    sums = ", ".join(f"CAST(sum({m}) AS BIGINT)" for m in METRICS)
    row = connection.execute(
        f"SELECT count(*), {sums} FROM read_parquet('{target / 'daily.parquet'}')"
    ).fetchone()
    assert row is not None
    result = dict(zip(["rows", *METRICS], row, strict=True))
    return {
        "engine": f"DuckDB {duckdb.__version__}",
        "seconds": round(seconds, 1),
        "totals": result,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=["spark", "duckdb"], required=True)
    parser.add_argument("--data", required=True, help="directory of .json.gz files")
    parser.add_argument("--out", required=True, help="directory for outputs")
    parser.add_argument("--cores", type=int, default=os.cpu_count() or 2)
    parser.add_argument("--memory", default="10g", help="driver memory / memory limit, e.g. 10g")
    arguments = parser.parse_args()

    files = sorted(str(path) for path in Path(arguments.data).glob("*.json.gz"))
    if not files:
        print(f"no .json.gz files in {arguments.data}", file=sys.stderr)
        return 2
    out = Path(arguments.out)
    out.mkdir(parents=True, exist_ok=True)
    runner = run_spark if arguments.engine == "spark" else run_duckdb
    result = runner(files, out, arguments.cores, arguments.memory)
    totals = result["totals"]
    assert isinstance(totals, dict)
    seconds = float(result["seconds"])  # type: ignore[arg-type]
    result.update(
        files=len(files),
        compressed_gb=round(sum(Path(f).stat().st_size for f in files) / 1e9, 2),
        cores=arguments.cores,
        memory=arguments.memory,
        events_per_second=round(totals["events"] / seconds) if seconds else None,
    )
    print(json.dumps(result))
    (out / f"result-{arguments.engine}.json").write_text(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
