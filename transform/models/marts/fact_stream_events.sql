-- One row per event that arrived through Kafka and is still kept (seven days),
-- with how long it took and whether the batch layer has it too.
--
-- It carries the repository's id and name, not a key to dim_repository: that
-- dimension is built from batch events, and a streamed repository may not be
-- in it.
with batch_hours as (

    select distinct source_hour at time zone 'UTC' as source_hour_utc
    from {{ source('raw', 'load_log') }}

)

select
    events.event_id,
    events.event_type,
    events.action,
    events.created_at_utc,
    events.event_date,
    events.actor_id,
    events.repo_id,
    events.repo_name,
    events.org_id,
    events.is_bot_actor,
    events.is_pull_request_merged,
    events.stream_source,
    events.kafka_topic,
    events.kafka_partition,
    events.kafka_offset,
    events.produced_at_utc,
    events.consumed_at_utc,
    -- From the producer sending the message to the warehouse storing it.
    epoch(events.consumed_at_utc - events.produced_at_utc) as seconds_in_pipeline,
    -- From the event happening on GitHub to the warehouse storing it.
    epoch(events.consumed_at_utc - events.created_at_utc) / 60 as event_age_minutes,
    batch.event_id is not null as is_in_batch,
    -- True when the batch layer has loaded the hour this event happened in, so
    -- its absence from the batch is not just a matter of time.
    batch_hours.source_hour_utc is not null as is_hour_in_batch
from {{ ref('stg_stream_events') }} as events
left join {{ ref('int_events') }} as batch
    on events.event_id = batch.event_id
left join batch_hours
    on date_trunc('hour', events.created_at_utc) = batch_hours.source_hour_utc
