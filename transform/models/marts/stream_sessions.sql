-- One row per run of the stream consumer, with what it read and how long the
-- events took. The timings come from the events still kept, so they are empty
-- for runs older than the stream's retention period.
with timing as (

    select
        kafka_topic,
        round(median(seconds_in_pipeline), 1) as median_seconds_in_pipeline,
        round(median(event_age_minutes), 1) as median_event_age_minutes
    from {{ ref('fact_stream_events') }}
    group by kafka_topic

)

select
    runs.kafka_topic,
    runs.consumer_group,
    runs.kafka_topic like 'github.events.live.%' as is_live_session,
    runs.started_at at time zone 'UTC' as started_at_utc,
    runs.finished_at at time zone 'UTC' as finished_at_utc,
    runs.batches,
    runs.messages,
    runs.already_applied,
    runs.events_inserted as events_stored,
    runs.duplicates,
    runs.dead_letters,
    runs.messages_waiting,
    timing.median_seconds_in_pipeline,
    timing.median_event_age_minutes
from {{ source('stream', 'consumer_runs') }} as runs
left join timing
    on runs.kafka_topic = timing.kafka_topic
