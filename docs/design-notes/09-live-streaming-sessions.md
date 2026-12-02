# 9. A live source and scheduled streaming sessions

## What it does

`ghaw stream produce-live` polls GitHub's public events feed (`https://api.github.com/events`) and sends each new event to Kafka once. The consumer from design note 8 loads the topic unchanged.

The daily run (`.github/workflows/daily.yml`) includes a session before the batch pipeline: it starts a Kafka broker, runs the producer for four minutes with the consumer beside it, and then the models and pages are built with the new events in them. `scripts/streaming_session.sh` is the session; `.github/workflows/streaming.yml` runs the same script on its own when started by hand.

```
GitHub events feed ──> produce-live ──> Kafka ──> consume ──> stream.events ──> quality page
   (polled every 60 s)                  (broker lives for one job)
```

## Result of the first session (1 December 2026)

| Measure | Value |
|---|---|
| Polls | 4, none failed |
| Events received and sent | 391 |
| Events stored | 391, no duplicates, no dead letters |
| Messages left unread at the end | 0 |
| Kafka to warehouse, median | 0.5 seconds |
| Event age on arrival, median | 353 minutes |

## What the session found

**The pipeline is fast and the data is old.** An event took half a second to get from Kafka into the warehouse, but had happened a median of nearly six hours earlier. I then looked at single pages of the feed directly: the events on one page were between five minutes and two days old. The delay is in how GitHub publishes events to this feed, not in anything this project runs. A dashboard built on this feed could say "updated seconds ago" and still be hours behind, which is why the page reports event age and not only pipeline delay.

**The live feed and GH Archive barely overlap.** Of 84 live events from hours the batch layer had already loaded, none was in the GH Archive files for those hours. A separate check of 14 live events against the two matching archive files gave the same answer. Both sources carry a small sample of public activity, so this is plausible, but the samples are small and I have not established the cause. The page shows the current figure after every daily run. A day later, once the batch layer had loaded all the hours those 391 events came from, 16 of them (4%) were in the archive files: a small overlap, not none.

## Decisions, and the alternatives

### Sessions, not a permanent stream

A stream that never stops needs a broker and a consumer that never stop, and those cost money. A session of a few minutes on a free runner exercises every part (a live source, a broker, the consumer, the positions, the published measurements) and is honest about its length. The same two commands would run continuously on a paid machine.

### The session is a step of the daily run

At first the session had a workflow and a schedule of its own, twice a day. In its first 24 hours GitHub started neither of them, while the daily run was started once on each day. So the session moved into the daily run, which does happen.

It runs before the batch pipeline, so the same run's models and pages include it. A session that fails must not stop the batch load, so the step is allowed to fail, everything else carries on, and the run is marked as failed in its last step. The cost is about six minutes on each daily run and one more thing that can turn it red.

**Alternative: an outside service that starts the workflow on time.** It needs a GitHub access token stored with a third party, which is more risk than this is worth.

**Alternative: make the session a task in the Airflow DAG.** The session is two processes side by side, and the broker belongs to the GitHub job, not to the pipeline. A DAG task would tie the DAG to this way of running it.

### Each session has its own topic

The broker is new every session, so its offsets start again from zero. The warehouse remembers the position per topic and partition (design note 8). If every session used one topic name, the stored position from the last broker would make the consumer skip the new broker's first messages. So the topic is named after the run (`github.events.live.<run id>`).

**Alternative: delete the stored position before each session.** That works, but it makes correctness depend on a clean-up step being remembered.

### The producer skips events it has already sent

The feed is a moving window, and two polls can return the same event. The producer remembers the last 5,000 event ids and sends each once. The consumer would drop the repeats anyway (it never stores an event id twice), so this only saves traffic; neither side relies on the other.

### The poller follows GitHub's rules

It waits the number of seconds GitHub asks for (`X-Poll-Interval`, currently 60), sends the previous answer's `ETag` so an unchanged feed costs nothing, and stops the session on a refusal (401, 403, 429) instead of retrying. A network error or a 5xx answer is counted and the next poll carries on.

### The loop is testable without GitHub or Kafka

`run_live` takes the function that fetches a page, the function that sends an event, and the clock. The tests script a feed (overlapping windows, an unchanged feed, a failure, a refusal) and run in milliseconds. One further test sends a scripted feed through a real broker in CI.

### Streamed events are kept for seven days

They carry full payloads, and the warehouse file is small on purpose. Seven days is long enough for the batch layer to load the same hours, so the two sources can be compared.

## What this does not show

- **A continuous stream.** About eight minutes a day in total.
- **Completeness.** One poll returned about 100 events a minute; public GitHub activity is far larger. This is a sample.
- **Fresh data.** See the first finding.
- **Sessions on time.** They happen when the daily run happens, which GitHub starts hours late (design note 4).
- **Streamed events in the models.** Added later: see [design note 10](10-streamed-events-in-the-models.md).
