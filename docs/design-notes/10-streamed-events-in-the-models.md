# 10. Streamed events in the models

## What it does

The dbt project now reads the stream tables as well as the batch tables.

```
raw.events ──> stg_events ──> int_events ──> fact_events, dimensions, summaries   (unchanged)
                                   │
                                   ├──────────────────────────────┐
stream.events ──> stg_stream_events ──> fact_stream_events ──> events_unified
stream.consumer_runs ───────────────────────┴──> stream_sessions ──> data-quality page
```

| Model | One row per | What it adds |
|---|---|---|
| `stg_stream_events` | Streamed event | The same cleaning as `stg_events` |
| `fact_stream_events` | Streamed event still kept | Seconds in the pipeline, age on arrival, whether the batch layer has the event, whether it has that hour |
| `stream_sessions` | Run of the consumer | Its counts and median timings |
| `events_unified` | Event, from either path | `arrived_by`: `batch` or `stream` |

`ghaw transform` now runs 81 steps: 13 models and seeds, 61 data tests and 7 unit tests.

## Decisions, and the alternatives

### Streamed events do not go into `fact_events`

The obvious way to "bring the stream into the models" is to union it into the existing fact table. I did not, for three reasons that come from the data (design note 9):

- The stream is a few minutes twice a day. Added to the fact table it would put bumps into every daily count that mean "a session ran", not "more happened".
- The live feed and GH Archive are different samples that barely overlap, so the sum would be neither.
- Streamed events are kept for seven days. A daily total that included them would change a week later with no change at the source.

So the batch tables, the star schema and the dashboard are exactly as they were, and a test checks that the fact table's row count is not changed by streamed events.

### The batch layer is the record; the stream fills the gap

`events_unified` holds every batch event, plus each streamed event the batch layer does not have, marked `arrived_by = 'stream'`. When both paths have an event, the batch copy is used. It is a view, so it is never out of step with the tables under it.

This is the usual arrangement when a fast path and a complete path exist side by side: the fast path answers "what is the latest we know", and the complete path corrects it later. The model's own comment says what it must not be used for: counts over time, because its stream part is a rolling seven-day window.

**Alternative: let the newest copy win.** That suits sources where the stream carries corrections. Here an event never changes after it is published, and the batch copy has been through reconciliation, so it is the safer one to keep.

### One set of rules for both paths

What counts as a bot and what counts as a merged pull request used to be written inside `stg_events`. They are now two macros (`transform/macros/event_rules.sql`) used by both staging models, so an event is classified the same way whichever path it took. A test sends a bot's merged pull request through the stream and checks both flags.

**Alternative: copy the expressions.** Shorter today, and the two copies would drift the first time GitHub changes how it reports a merge, as it did in 2026.

### No key to `dim_repository`

`dim_repository` is built from batch events. A repository seen only by the stream is not in it, so `fact_stream_events` carries the repository's id and name directly. A join would silently drop exactly the events that make the stream worth having.

### The page reads the models

The data-quality page used to compute its streaming figures with its own SQL. It now reads `stream_sessions` and `fact_stream_events`, so what is published has been through the models' tests: every message a run read is accounted for, no event is stored before it was sent, and event ids are unique.

### The stream tables always exist

dbt fails if a source table is missing. Opening the warehouse now creates the stream tables, empty, so the models build in a warehouse that has never had a streaming session.

## What this does not show

- **Streamed data on the dashboard.** By decision, above.
- **History of streamed events.** They leave after seven days; only the consumer-run counts are kept, so old sessions lose their timings.
- **An incremental stream model.** `fact_stream_events` is rebuilt in full each run, which is right for a few thousand rows and would not be for a continuous stream.
