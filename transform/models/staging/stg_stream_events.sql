-- One row per event that arrived through Kafka, for the streamed data currently
-- kept (seven days). The consumer never stores an event id twice, so no
-- duplicates need removing here.
with events as (

    select
        event_id,
        event_type,
        payload ->> '$.action' as action,
        created_at at time zone 'UTC' as created_at_utc,
        actor_id,
        actor_login,
        repo_id,
        repo_name,
        org_id,
        org_login,
        payload,
        source as stream_source,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        produced_at at time zone 'UTC' as produced_at_utc,
        consumed_at at time zone 'UTC' as consumed_at_utc
    from {{ source('stream', 'events') }}

)

select
    events.event_id,
    events.event_type,
    events.action,
    events.created_at_utc,
    cast(events.created_at_utc as date) as event_date,
    events.actor_id,
    events.actor_login,
    {{ is_bot_actor('events', 'bots') }} as is_bot_actor,
    events.repo_id,
    events.repo_name,
    events.org_id,
    events.org_login,
    {{ is_pull_request_merged('events') }} as is_pull_request_merged,
    events.stream_source,
    events.kafka_topic,
    events.kafka_partition,
    events.kafka_offset,
    events.produced_at_utc,
    events.consumed_at_utc
from events
left join {{ ref('known_bot_logins') }} as bots
    on events.actor_login = bots.actor_login
