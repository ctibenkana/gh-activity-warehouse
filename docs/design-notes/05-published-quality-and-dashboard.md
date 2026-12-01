# 5. The public dashboard and data-quality page

## What it does

`ghaw publish` writes two HTML pages from the warehouse:

- **Dashboard:** events per day, events by type, most starred repositories.
- **Data quality:** seven checks with their results, loads by day, quarantine reasons and schema drift.

The daily run publishes them to GitHub Pages: https://ctibenkana.github.io/gh-activity-warehouse/

## The checks

| Check | Passes when | Otherwise |
|---|---|---|
| Freshness | The newest loaded hour is at most 30 hours old | Warning; failure beyond 54 hours |
| Completeness | No hour is missing in the last 7 days loaded | Warning |
| Reconciliation | For every hour, lines read = loaded + quarantined + duplicates | Failure |
| Quarantine rate | At most 0.1% of lines were quarantined | Warning |
| Schema drift | Nothing beyond the reviewed baseline | Warning |
| Volume | The newest complete day is within 50% of the median of up to 7 complete days before it | Warning |
| Model tests | Every dbt model and test in the last build passed | Failure; warning if results are missing |

## Decisions, and the alternatives

### The quality page is public, and shows failures

Most pipelines keep their health private. This one publishes it, including on the days it is bad.

- **Why:** a published check is one that has to be true. It also answers the question a reader of the dashboard should ask first: can these numbers be trusted today?
- **The page is written even when the run fails.** In the DAG, `publish` runs whatever happened upstream, while `status` keeps the normal rule, so a failed step still marks the run as failed. Tested by adding a failing dbt test: the page showed "1 of 7 checks failed", and the run exited with an error.
- **Alternative: publish only after a successful run.** Then the page would show yesterday's good result on exactly the day it matters.

### Failure and warning mean different things

A check fails only when the data is known to be wrong or unusable: lines unaccounted for, a model test failing, data more than two days stale. Things that need a person to look, but may be fine, are warnings: a gap, unusual volume, a new field.

- **Why:** an alert that fires for things that turn out to be fine gets ignored. GH Archive's volume fell by more than half between months in 2026 with nothing wrong in this pipeline; that should prompt a look, not page someone.

### Thresholds are constants in the code, with reasons

Each threshold is a named constant with a comment saying where the number comes from. Freshness, for example: the daily run loads a day about three hours after it ends, so the newest hour is normally between 3 and 27 hours old; 30 allows for a slow run.

- **Limit:** the volume check compares against a median of recent days, so a slow decline never trips it. It also needs two complete days before it says anything.

### Only complete days appear on the dashboard

A day is shown once all 24 of its hours are loaded.

- **Why:** a day in progress looks like a collapse in activity. The first version of this page made that mistake with a day that had three hours loaded.

### The dashboard says what the data is not

A note at the top states that GH Archive now carries a small part of GitHub's activity and that push events are missing from most hours. (The note first said "no push events". On 1 December 2026 a check of seven recent hours found push events in one of them, 2026-11-30-12, and none in the other six, so the wording was corrected.) "Most starred" is a ranking within this sample.

### Plain HTML, generated in Python

The pages are strings built in `site.py`, with inline CSS and SVG and about ten lines of JavaScript for tooltips. Every name from the data is escaped.

- **Why:** two pages with three charts do not need a dashboard product, a JavaScript build, or a server. The whole site is two files that any static host can serve, and tests can read them.
- **Alternative: a BI tool or a notebook-based site generator.** Faster for many charts and ad hoc exploration; it would add a second toolchain to keep working.
- **Chart choices:** one colour throughout, because each chart shows a single series; values printed at the bar ends; a table view under the time chart; light and dark themes. Status is never shown by colour alone: each has an icon and a word.

## Not done

- No alert is sent yet when a check fails; that is the next step.
- The checks describe the warehouse's own bookkeeping. They cannot tell whether GH Archive itself is missing events.
