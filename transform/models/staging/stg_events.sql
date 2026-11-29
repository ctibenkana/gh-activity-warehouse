-- One row per GitHub event, cleaned and typed, for the raw data currently kept.
-- Raw data is pruned after a retention period; int_events keeps the history.
--
-- The raw layer is replaced hour by hour, so one event can only appear twice if
-- the source published it in two different hourly files. The earliest wins.
with ranked as (

    select
        *,
        row_number() over (
            partition by event_id
            order by source_hour, loaded_at
        ) as occurrence
    from {{ source('raw', 'events') }}

),

events as (

    select
        event_id,
        event_type,
        payload ->> '$.action' as action,
        -- Times are kept as UTC wall-clock values so that dates never depend on
        -- the time zone of whoever runs the query.
        created_at at time zone 'UTC' as created_at_utc,
        actor_id,
        actor_login,
        repo_id,
        repo_name,
        org_id,
        org_login,
        payload,
        source_hour at time zone 'UTC' as source_hour_utc,
        loaded_at at time zone 'UTC' as raw_loaded_at_utc
    from ranked
    where occurrence = 1

)

select
    events.event_id,
    events.event_type,
    events.action,
    events.created_at_utc,
    cast(events.created_at_utc as date) as event_date,
    events.actor_id,
    events.actor_login,
    coalesce(events.actor_login like '%[bot]' or bots.actor_login is not null, false)
        as is_bot_actor,
    events.repo_id,
    events.repo_name,
    events.org_id,
    events.org_login,
    -- GitHub reported a merge as action "closed" with merged = true until 2026,
    -- and as action "merged" since. Both are recognised.
    events.event_type = 'PullRequestEvent' and (
        coalesce(events.action = 'merged', false)
        or (
            coalesce(events.action = 'closed', false)
            and coalesce(events.payload ->> '$.pull_request.merged' = 'true', false)
        )
    ) as is_pull_request_merged,
    events.source_hour_utc,
    events.raw_loaded_at_utc
from events
left join {{ ref('known_bot_logins') }} as bots
    on events.actor_login = bots.actor_login
