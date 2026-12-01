# 8. A streaming path through Kafka

## What it does

A second way into the warehouse, next to the hourly batch load:

```
GH Archive file ──> producer ──> Kafka topic (3 partitions) ──> consumer ──> stream.events
                                                                       └──> stream.dead_letters
```

| Command | What it does |
|---|---|
| `ghaw stream produce --hour H` | Sends every line of one hourly file to the topic as one message |
| `ghaw stream consume` | Reads the topic into the warehouse in batches, until the topic goes quiet |
| `ghaw stream compare --hour H` | Checks that the stream and the batch load hold the same events for that hour |

The code is in `src/ghaw/stream.py`. A broker for local use is in `streaming/compose.yml`.

## Why it exists

Three of the adverts this project answers ask for streaming, two of them for Kafka by name. The batch pipeline has no need for it, so this is a separate path with its own tables, and the batch load stays the record the models are built from.

## Result

On every change, CI starts a Kafka 4.4 broker, sends one real hour through it and compares the result with the batch load of the same hour. For hour 2026-11-30-12:

| | Batch load | Through Kafka |
|---|---|---|
| Lines or messages read | 6,825 | 6,825 |
| Events stored | 6,824 | 6,824 |
| Rejected | 1 quarantined | 1 dead letter |
| Events in one and not the other | 0 | 0 |

The producer sent the hour in 0.6 seconds (about 12,000 messages a second) and the consumer stored it in 14 transactions. This is one small hour on one broker, so it shows the path is correct, not that it is fast.

## Decisions, and the alternatives

### The consumer's position is stored in the warehouse, with the events

Kafka delivers at least once: a consumer that crashes after storing a batch, but before telling Kafka so, receives that batch again. The usual consumer commits its position to Kafka, and then either loses data (commit first) or stores it twice (store first).

Here each batch is one warehouse transaction that writes the events, the dead letters, a batch record and the next offset to read for each partition (`stream.offsets`). When the consumer starts, it asks the warehouse where to continue and seeks there. A batch is therefore applied completely or not at all, and a batch delivered twice is recognised by its offsets and skipped.

Offsets are still committed to Kafka after each batch, but only so that Kafka's own tools can show how far behind the consumer is. Nothing reads them back.

**Alternative: Kafka transactions.** They give exactly-once between Kafka topics. They do not cover a database outside Kafka, so they would not help here.

### Duplicate events are a separate problem, solved separately

Storing the position stops a *message* being applied twice. It does not stop the same *event* arriving as two messages, for example when a file is sent twice. So an event whose id is already in `stream.events` is not inserted again. The producer also runs in idempotent mode, so its own retries cannot create duplicates or reorder a partition.

### Every message is accounted for

Each batch must satisfy

```
messages = already applied + events inserted + duplicates + dead letters
```

or the transaction is rolled back. It is the same rule as the batch load's reconciliation (design note 1).

### Bad messages go to a table, and the consumer carries on

A message that is not valid JSON, lacks a required field, is empty or is not UTF-8 is stored in `stream.dead_letters` with its topic, partition, offset and the reason. One broken message cannot stop the stream, and none disappears.

**Alternative: a dead-letter topic.** That is the common choice when other systems need to consume the failures. Nothing else reads them here, and a table can be queried.

### The key is the repository

Messages are keyed by repository id, so all events of one repository go to one partition and are read in the order they were sent. Lines too broken to have a repository id get no key.

### It is tested against a real broker

`tests/test_stream.py` tests the transaction logic with no Kafka at all, which is why that logic lives in one function (`apply_batch`) that takes plain messages. `tests/test_stream_kafka.py` runs against a real broker in CI and covers the cases that matter:

- a file goes through and every count adds up;
- a new consumer group, which Kafka would start from the beginning, reads nothing, because the warehouse says everything is read;
- an empty warehouse reads everything, although Kafka says the group is finished;
- a consumer killed after its first batch is continued with no message lost or repeated;
- a file sent twice adds nothing the second time.

## What this does not show

- **A live source.** The messages come from a finished hourly file, sent as fast as the broker accepts them. Nothing here is real time yet.
- **A broker that is always on.** The broker exists only for the length of a CI job. A permanent one costs money.
- **More than one consumer.** DuckDB allows one writing process, so the three partitions are read by a single consumer. Running several would need a warehouse that accepts concurrent writers.
- **Scale.** The duplicate check looks up every incoming event id in the whole table, which is fine for thousands of events and would need a time window for billions.
- **Models.** The dbt models still read only the batch layer.

## Next

1. A live producer that polls GitHub's public events API.
2. A short streaming session on a schedule, with its lag and throughput published on the data-quality page.
