# 6. Incremental models, retention and alerts

## What it does

- A new model, `intermediate.int_events`, keeps one slim row per event permanently and is updated incrementally.
- `ghaw prune` deletes raw data older than 14 days.
- `ghaw alert` sends a Discord message when a run fails or a check does not pass.

```
raw.events (14 days, full payload)
   |
staging.stg_events (view over what raw still holds)
   |
intermediate.int_events (permanent, incremental, no payload)
   |
marts.* (rebuilt from int_events on every run)
```

## The problem this solves

Raw events are bulky: about 700 MB of warehouse for one busy hour of 2023 data, almost all of it payload. Keeping them forever is not affordable, and they can always be fetched again from GH Archive. But until now every model was rebuilt from the raw layer, so deleting raw data would have deleted history from the dashboard.

## Decisions, and the alternatives

### Keep a slim permanent table, prune the bulky one

`int_events` holds the columns the marts need and no payload. The marts are built from it, so the raw layer can be pruned without losing a single event from the fact table.

- **Why:** it separates two needs that pull in different directions: the raw layer should hold exactly what the source sent, and history should be cheap to keep.
- **Alternative: keep raw data forever.** Simplest, and right when storage is cheap or the source cannot be re-read.
- **Alternative: make every mart incremental.** Avoids the middle table, but each mart then needs its own incremental logic, and `dim_repository` (which derives versions from the order of events) is hard to maintain incrementally. One incremental table and cheap full rebuilds on top is easier to get right.
- **Cost:** if a rule in `stg_events` changes, only the raw data still kept can be reprocessed (`ghaw transform --reprocess-all`). Older history keeps the old rule unless those hours are backfilled into the raw layer again first.

### Process the hours that changed, not the hours that are recent

Each run reprocesses the hours whose raw load is newer than anything already in `int_events`. It deletes those hours from the table and inserts them again as a whole.

- **Why:** this picks up yesterday's hours, late hours, and a corrected hour from three weeks ago, with the same rule and no guessed window. Because an hour is replaced as a whole, events that a corrected file no longer contains disappear, which a row-by-row merge would not do.
- **Alternative: a look-back window** ("reprocess the last three days"). The usual approach, and it silently ignores anything older than the window.
- **Alternative: merge on the event ID.** Updates and inserts, but never removes.
- **An event published in two hourly files** stays with the hour that already holds it.

### A full refresh is switched off for this table

dbt's `--full-refresh` rebuilds an incremental model from its inputs. For `int_events` that would keep only the last 14 days and discard the rest without any error. The model sets `full_refresh = false`, so the flag is ignored for it.

### Pruning checks for itself that it is safe

`ghaw prune` refuses to delete anything unless `int_events` exists and already contains every event it is about to delete. In the DAG it also runs only after the models have built and passed their tests.

- **Why two safeguards:** the task order protects the scheduled run; the check inside the command protects against someone running it by hand at the wrong moment.
- **Age is measured from the newest loaded hour, not from the clock.** A warehouse that has been idle for a month does not lose its raw data the next time it starts.
- **The load log and drift records are never pruned.** They are small, and the quality checks need them.
- **Limit:** DuckDB reuses the space freed by deleted rows but does not shrink the file, so pruning stops the file growing; it does not make it smaller.

### Alerts: say nothing when nothing is wrong

A message is sent when the run failed or a check is at warning or failure. A normal run sends nothing.

- **Why:** a daily "all good" message trains people to ignore the channel.
- **The alert is a step in the GitHub workflow, not a task in the DAG**, so it also fires when the DAG itself could not start. On a real Airflow deployment the equivalent is a failure callback.
- **The webhook address is a secret** (`GHAW_DISCORD_WEBHOOK`). Without it the message is printed in the run log and nothing is sent.
- **Limit:** a warning that persists, such as accepted drift not yet added to the baseline, is repeated every day until it is dealt with.

## Tested

| Case | Result |
|---|---|
| Second run after loading one new hour | Only the new hour is processed; earlier rows are not rewritten |
| An old hour is reloaded with a corrected file | Its removed event disappears from the fact table, its new event appears |
| The same event arrives in two hourly files | Kept once, with the first hour |
| Raw data pruned, then another run | Fact table still holds the old events; the renamed repository still has both versions |
| Prune before the models have run, or with unmodelled events | Refuses and says why |
| A rule changes | `--reprocess-all` applies it to the raw data still kept |

On the real local warehouse: after pruning to one day, the raw layer held 111,364 events and the fact table still held all 119,824.
