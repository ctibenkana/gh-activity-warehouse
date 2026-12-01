# 4. Airflow and the daily run

## What it does

`orchestration/dags/ghaw_daily.py` is an Airflow DAG with four tasks in a line:

```
load_day ──> fill_recent_gaps ──> transform ──> status
```

| Task | Command | Purpose |
|---|---|---|
| `load_day` | `ghaw backfill` for the 24 hours of the previous day | Load the day that just finished |
| `fill_recent_gaps` | `ghaw backfill --only-missing` over the last three days | Pick up hours that were late or failed before |
| `transform` | `ghaw transform` | Rebuild and test the dbt models |
| `status` | `ghaw status` | Print what the warehouse now holds |

A GitHub Actions workflow (`.github/workflows/daily.yml`) runs the DAG every day. It is requested at 02:30 UTC and again at 08:47, 14:47 and 20:47.

**Why four times.** GitHub does not promise when a scheduled run starts. On this repository the first 02:30 run started at 11:59 UTC, nine and a half hours late, and a weekly check due at 05:17 started at 17:02. One request a day would leave the pages a day stale whenever GitHub was slow or dropped the request. Four requests cost about 90 seconds each and are safe because loading a day twice gives the same result as loading it once (design note 2). The alternative, an outside service calling GitHub to start the run on time, needs an access token stored with a third party, which is more risk than a late dashboard justifies.

## Decisions, and the alternatives

### Airflow sequences the work; it does not contain it

Every task is a shell command that runs `ghaw` in the pipeline's own environment. The DAG file has no pipeline logic in it.

- **Why:** each step can be run by hand exactly as Airflow runs it, which is how problems get debugged. The pipeline can be tested without Airflow, and moved to another orchestrator by rewriting one small file.
- **Alternative: Python tasks that import the pipeline code.** Gives finer control and passes data between tasks, but ties the pipeline to Airflow's Python environment.

### Airflow has its own environment

Airflow is installed from `orchestration/pyproject.toml`, apart from the pipeline's dependencies.

- **Why:** Airflow brings about 130 packages with firm version requirements, and dbt brings its own. Installed together, one upgrade can block the other. Apart, they never need to agree.
- **Alternative: one environment for everything.** Simpler to set up, and the usual source of dependency conflicts in Airflow projects.

### Each run handles one finished day, and says which

The run's logical date is the day it runs for; it loads the day before. Running the DAG for 2026-11-29 loads all of 2026-11-28. The date comes from Airflow, never from the clock inside a task.

- **Why:** a run can be repeated for any past date and does the same thing. A task that asked "what is yesterday?" would load a different day when re-run a week later.

### Reload the day, then fill gaps

`load_day` reloads all 24 hours even if some are present. `fill_recent_gaps` then looks back three days and loads only what is missing.

- **Why:** together they make the run self-healing. A missed day, a late file or a lost warehouse is repaired by the next ordinary run, with no manual backfill.
- **This is only safe because loads replace an hour as a unit** (note 1). With append-style loads, reloading the day would duplicate it.

### Loading retries; testing does not

The two loading tasks retry twice, five minutes apart. `transform` and `status` do not retry.

- **Why:** a failed download is often fine five minutes later. A failed data test will fail the same way again, and retrying it only delays the alert.

### One run at a time

The DAG allows one active run, and the GitHub workflow has a concurrency group. DuckDB allows one writer per file.

## How it runs without an Airflow server

A normal Airflow deployment keeps a scheduler, an API server and a database running all the time. That needs a machine that is always on.

Here, GitHub Actions is the clock. Once a day it starts a fresh machine, installs both environments, and runs:

```
airflow dags test ghaw_daily <date>
```

This executes one complete run of the DAG in a single process: same DAG file, same task order, same retries, same templated dates. Then the machine is discarded.

**What this is not.** There is no scheduler deciding when to run, no web interface, no history of runs inside Airflow, and no parallel tasks. `dags test` is a tool meant for trying a DAG out, used here as a runner. The DAG file itself is ordinary and would run unchanged on a real deployment; that is planned for the paid cloud step.

- **Why do it this way:** it costs nothing, and the part worth showing (how the work is split into tasks, what retries, how dates are handled) is all in the DAG file.
- **Alternative: skip Airflow and call the four commands from the workflow directly.** Honest and even simpler. But then the orchestration design would exist only as lines in a CI file.

## Where the data lives between runs

For now the warehouse file is kept in the GitHub Actions cache: restored at the start of a run and saved at the end.

- **This is interim.** GitHub removes cache entries that go unused for a week and limits the total size, so it is not durable storage. If the cache is lost, the next run starts empty and reloads three days; older history would be gone.
- **The plan** is a hosted DuckDB service (MotherDuck's free plan), which only needs `GHAW_DATABASE` to change. Until retention is added in step 6 the file grows by roughly 150 MB a day.

## Measured

On a laptop, for logical date 2026-11-29:

| Run | What happened | Time |
|---|---|---|
| First, empty warehouse | 72 hours loaded (the day plus two days of gaps), 358,366 events, 47 dbt steps passed | 3 min 34 s |
| Second, same date | Day reloaded, gap step skipped all 72 hours, same 358,366 events | under 1 min |
| With an unwritable warehouse path | `load_day` failed three times (two retries, five minutes apart), later tasks did not run, exit code 1 | 10 min |

The third row matters: a failed task makes the command exit non-zero, so the GitHub run is marked failed.
