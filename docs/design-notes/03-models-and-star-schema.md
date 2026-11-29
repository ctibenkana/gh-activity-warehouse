# 3. Models and the star schema

## What it does

`ghaw transform` runs the dbt project in `transform/`. It turns the raw events into a cleaned staging model and a star schema, and tests the result.

```
raw.events
   |
staging.stg_events             one row per event, cleaned
   |
marts.dim_date                 one row per day
marts.dim_actor                one row per account
marts.dim_repository           one row per version of a repository
marts.fact_events              one row per event, with keys to the three dimensions
   |
marts.repo_daily_activity      one row per repository per day
marts.trending_repositories    top 100 repositories by stars, per week
```

## Decisions, and the alternatives

### A star schema: one fact table, three dimensions

`fact_events` holds one row per event with the keys and a few flags. Descriptions of the things events refer to (the day, the account, the repository) live in their own tables.

- **Why:** questions about this data are nearly all "count events, grouped by something about the repository, the account or the date". A star schema answers those with one join per grouping, and a change to how a repository is described is made in one place.
- **Alternative: one wide table** with everything repeated on every row. Faster to query and common in columnar warehouses, but a rename would then have to be handled in every query that groups by repository name.
- **Alternative: query the raw JSON directly.** No modelling work, but every analyst re-implements the same rules (what is a merge, what is a bot) slightly differently.

### Repositories keep their history

`dim_repository` has one row per version of a repository. A new version starts when the name changes, which covers renames and transfers to another owner. Each version has `valid_from`, `valid_to` and `is_current`, and `fact_events` points at the version that was current when the event happened.

- **Why:** GitHub's numeric repository ID never changes, but the name does. Without history, yesterday's activity silently moves to today's name, and a report run twice gives different answers. In one real day of data, 43 repositories changed name.
- **How:** the versions are derived from the events themselves: order each repository's events by time, and start a version wherever the name differs from the previous event.
- **Alternative: keep only the latest name.** Simpler and right for many reports; `trending_repositories` does exactly this by joining to the current version. The history is there for the cases that need it.
- **Alternative: dbt snapshots.** The standard tool when the source only shows current state. Here the source is a log of events with the name on every one, so the history can be rebuilt exactly, including for backfilled periods, which a snapshot cannot do.
- **Limit:** a rename is only seen when an event happens after it. The `valid_from` of a new version is the first event under the new name, not the moment of the rename.

Accounts are handled the simpler way: `dim_actor` keeps the most recent login only. Nothing so far needs login history, and it can be added the same way if that changes.

### Times are stored as UTC wall-clock values

Staging converts every timestamp to UTC and derives the date from that. The dbt profile also sets the session time zone to UTC.

- **Why:** DuckDB shows time-zone-aware timestamps in the local zone of whoever is connected. A day boundary that depends on the laptop's settings would put the same event on different dates for different people.

### Business rules live in staging, once

Two rules are defined in `stg_events` and nowhere else:

- **A merged pull request.** GitHub reported a merge as action `closed` with `merged = true` until 2026, and as action `merged` since. Both are recognised, so history and current data count the same way.
- **A bot.** A login ending in `[bot]`, or one listed in the `known_bot_logins` seed file. In one real day, 31% of events came from bots, so any "activity" figure needs this flag. The rule misses bots that use ordinary account names.

### Three kinds of tests

| Kind | Example | What it protects |
|---|---|---|
| Column tests | `event_id` is unique and not null; every `repository_key` in the fact exists in the dimension | The shape of each table |
| Whole-table tests (in `transform/tests/`) | The fact has exactly as many rows as the raw layer has distinct events; a repository's versions form an unbroken chain with one current row; the daily summary adds up to the fact | That no step loses or duplicates rows |
| Unit tests | Given three events with two names, the dimension has two versions with these dates | The logic of a model, on hand-written input, without real data |

`dbt build` runs models and tests together in dependency order, so a failed test stops the models that depend on it.

An unknown event type only raises a warning here. It was already recorded as drift when it was loaded, and blocking every model because GitHub added an event type would be the wrong trade.

### Everything is rebuilt on each run, for now

All marts are plain tables rebuilt from scratch. On one day of current data the whole build takes about two seconds. Incremental models come in step 6, when there is enough data for the difference to matter and a full rebuild to compare against.

### The warehouse location comes from the environment

`profiles.yml` is in the repository and reads the path from `GHAW_DATABASE`, which `ghaw transform` sets. There are no credentials in it. The same project can later be pointed at Snowflake or BigQuery by adding an output.

## Measured

On 27 hours of real data (28 to 29 November 2026): 119,824 events, 48,037 accounts, 60,509 repositories of which 43 had more than one version, 36,979 events from bots. 47 models, tests and unit tests pass in about 2 seconds.

## Not done

- No SQL linter yet.
- dbt 2 exists and is the default for new installations. This project uses dbt Core 1.12, which is what the DuckDB adapter supports today; moving is a later decision.
