-- The permanent, slim record of every event: one row per event, without the
-- bulky payload. The raw layer is pruned after a retention period; this table
-- is what the marts are built from, so history survives the pruning.
--
-- Incremental by source hour. Each run reprocesses exactly the hours whose raw
-- load is newer than anything already here: yesterday's hours, hours that
-- arrived late, and hours that were reloaded after a fix, however old.
-- Those hours are deleted from this table and inserted again as a whole, so a
-- corrected hour replaces its earlier version.
--
-- full_refresh is off on purpose: rebuilding from scratch would keep only what
-- the raw layer still holds and silently drop older history.
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='source_hour_utc',
        on_schema_change='fail',
        full_refresh=false
    )
}}

with changed_hours as (

    select distinct source_hour at time zone 'UTC' as source_hour_utc
    from {{ source('raw', 'load_log') }}
    {% if is_incremental() and not var('reprocess_all') %}
        where loaded_at at time zone 'UTC' > (
            select coalesce(max(raw_loaded_at_utc), timestamp '1970-01-01') from {{ this }}
        )
    {% endif %}

)

select
    events.event_id,
    events.event_type,
    events.action,
    events.created_at_utc,
    events.event_date,
    events.actor_id,
    events.actor_login,
    events.is_bot_actor,
    events.repo_id,
    events.repo_name,
    events.org_id,
    events.org_login,
    events.is_pull_request_merged,
    events.source_hour_utc,
    events.raw_loaded_at_utc
from {{ ref('stg_events') }} as events
where
    events.source_hour_utc in (select changed_hours.source_hour_utc from changed_hours)
    {% if is_incremental() %}
        -- An event the source published in two hourly files stays with the hour
        -- that already holds it.
        and events.event_id not in (
            select existing.event_id
            from {{ this }} as existing
            where existing.source_hour_utc not in (
                select changed_hours.source_hour_utc from changed_hours
            )
        )
    {% endif %}
