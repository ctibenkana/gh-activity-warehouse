# 2. Backfilling a range, and noticing when the source changes

## What it does

- `ghaw backfill --from 2026-11-28-0 --to 2026-11-28-23` loads every hour in a range.
- Each load compares what it reads with a baseline of known event types and fields, and records anything new in `raw.schema_drift`.
- `ghaw status` shows what is loaded, which hours are missing, and what has drifted.

## Decisions, and the alternatives

### A backfill is the single-hour load, repeated

Backfill adds no loading logic of its own. It walks the range and calls the same repeat-safe load as `ghaw ingest`.

- **Why:** there is one code path to test and trust. Because each hour is replaced as a whole, a backfill can be interrupted and started again without any clean-up.
- **Default is to reload; `--only-missing` skips hours already on record.** Reloading is the safe default after a bug fix, when the stored data is what is wrong. Skipping is for catching up cheaply.
- **Alternative: load many hours in one transaction.** Faster, but one bad hour would discard the work of all the others.

### One bad hour does not stop the rest

Each hour ends as loaded, skipped, not published, or failed. A failure is printed and counted, the loop continues, and the command exits non-zero at the end.

- **Why:** on a month-long backfill, a single network error should cost one hour, not the remaining three weeks. The non-zero exit means a scheduler still sees that something went wrong.
- **An hour that GH Archive never published is reported, not treated as a failure.** The source has real gaps, and retrying will not fill them. They show up under "hours missing" in `ghaw status`.
- **Alternative: stop at the first error.** Simpler to reason about, and right for a pipeline where later steps depend on earlier ones. Here the hours are independent.

### A guard against typing the wrong year

Ranges longer than 31 days are refused unless `--max-hours` is raised. A full 2025 hour is about 150 MB to download and 700 MB to store, so a mistyped year could fill a disk.

### Drift is recorded, not rejected

A new event type, a new top-level field, or a new payload field for a known event type produces a row in `raw.schema_drift` with a count and an example event ID. The events themselves are loaded as usual.

- **Why:** an event with an unfamiliar field is still a real event. Rejecting it would turn every change at the source into data loss. Recording it means the change is seen on the first run where it happens, instead of being discovered later as a model that quietly stopped matching.
- **This differs from the quarantine on purpose.** Quarantine is for lines that cannot be used at all (no ID, no time, no repository). Drift is for lines that are usable but different.
- **Alternative: fail the run on any unknown field.** Appropriate when a consumer needs a strict contract. GH Archive makes no such promise, and its format has changed several times.
- **Alternative: ignore unknown fields.** That is what most pipelines do, and it is how changes go unnoticed.

### The baseline is a generated file that is reviewed

`src/ghaw/known_schema.py` lists the event types and fields seen in five sample hours from 2023 to 2026. It is produced by `scripts/build_known_schema.py` and committed.

- **Why:** accepting a new field becomes a visible change in version control, with a reviewer, instead of something the pipeline learns silently.
- **Limit:** only additions are detected. A field or event type that stops arriving is a volume question, handled by the quality checks in a later step. Only the first level of the payload is compared; changes deeper inside nested objects are not seen.

## What the samples show about the source

Building the baseline made the history of the feed visible:

| Sample hour | Events | Push events | Notes |
|---|---|---|---|
| 2023-06-14-15 | 180,807 | 92,925 | Push payload includes `commits`, `size`, `distinct_size` |
| 2025-03-12-15 | 283,110 | 168,118 | Same shape |
| 2026-04-15-15 | 158,392 | 127,635 | Push payload has lost `commits`, `size`, `distinct_size`; `DiscussionEvent` appears; pull request and issue events gain `assignee`, `label` fields |
| 2026-11-25-15 | 4,054 | 0 | No push, create or delete events at all |

So within three years the feed gained a type, changed the shape of its most common event, and then lost that event entirely. This is the case for recording drift.

## Measured

A real day, 2026-11-28 (24 hours): 106,847 events in 92 seconds, download included. No drift against the baseline. Two lines were quarantined, both fork events whose `repo` field was an empty object. Hourly counts were between 4,145 and 4,935, which is unusually flat across a day and suggests the feed is now capped or sampled; this has not been confirmed.
