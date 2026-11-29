# 1. Loading one hour

## What it does

`ghaw ingest --hour 2026-11-25-15` downloads one file from GH Archive, checks every line, and loads the result into three tables in the `raw` schema: `events`, `quarantine` and `load_log`.

## Decisions, and the alternatives

### The unit of work is one hour, replaced as a whole

GH Archive publishes one file per UTC hour, so an hour is the natural unit. Loading an hour means: in one transaction, delete everything stored for that hour, insert the file's contents, and write one row to the load log.

- **Why:** the load can be repeated safely. A retry after a crash, a re-run after a bug fix and a backfill over a month are all the same operation. If the load fails, the transaction rolls back and the previous contents of that hour remain.
- **Alternative: append, then remove duplicates later.** Simpler to write, but a retry doubles the data until the clean-up runs, and every downstream query has to remember to remove duplicates.
- **Alternative: merge row by row on the event ID.** Handles updates, but GitHub events never change after they are published, so the extra cost buys nothing here. It also cannot remove rows that a corrected file no longer contains.

### Every line is accounted for

Each line becomes exactly one of: a loaded event, a quarantined line, or a duplicate of an event seen earlier in the same file. The load checks `lines read = loaded + quarantined + duplicates` and exits with an error if it does not hold.

- **Why:** the common way pipelines lose data is silently, by skipping records that fail to parse. A count that must balance makes loss visible on the run where it happens.
- **Alternative: let the database skip unreadable lines** (`ignore_errors`). Faster, but the skipped lines leave no trace.

### Validation happens in Python, loading in DuckDB

Python reads the file and decides line by line. Accepted events are written to a temporary file that DuckDB then loads in one statement.

- **Why:** deciding per line needs a reason per line, which is easy in Python. Inserting hundreds of thousands of rows one at a time from Python is slow, so the bulk insert is left to the database.
- **Alternative: validate in SQL.** One fewer step, but rejecting a line with a specific reason and keeping its original text is awkward when the whole file is read as a table.

### The payload is stored as JSON, not as columns

Only the fields common to every event (ID, type, time, actor, repository, organisation) become columns. The `payload`, which has a different shape for each event type, is stored as JSON.

- **Why:** the raw layer should hold what the source sent. If GitHub adds a field or a new event type, the load keeps working and nothing is lost; turning payloads into columns is the job of the models built on top.
- **Alternative: a table per event type.** Faster to query, but every change at the source becomes a failed load.

### What counts as a bad line

A line is quarantined when it is not a JSON object, or lacks an ID, a type, a parseable time with a time zone, a numeric actor ID, a numeric repository ID with a name, or a payload object. Unknown event types are accepted for now; flagging them is part of the next step.

## Measured

| Hour | File | Events loaded | Duplicates | Rejected | Time | Peak memory | Warehouse size |
|---|---|---|---|---|---|---|---|
| 2026-11-25-15 | 4.4 MB | 4,054 | 0 | 0 | 3 s | not measured | 9 MB |
| 2023-06-14-15 | 93.8 MB | 180,801 | 6 | 0 | 29 s | 1.5 GB | 698 MB |

Measured on a 16 GB laptop, download included. The 2023 hour shows that storing full payloads costs about 700 MB per busy hour, so months of history cannot be kept this way in a small warehouse; the benchmark step will need a compact format and a trimmed payload.

GH Archive's hourly files have shrunk sharply: the same weekday hour was about 147 MB compressed in March 2025 and 4 to 6 MB in November 2026, and the recent file contains no push events at all. The cause has not been investigated. It matters for later steps: volume checks need to cope with a source that changes this much, and the scale benchmark should use 2023 to 2025 data.
