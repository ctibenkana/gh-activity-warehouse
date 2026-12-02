-- Every event the warehouse knows about, whichever way it arrived: one row per
-- event. The batch layer is the record. A streamed event is added only while
-- the batch layer does not have it, and is marked as such.
--
-- The stream part is a rolling window: streamed events are kept for seven days,
-- so one that never reaches the batch layer leaves this view after a week.
-- Counts over time should therefore use fact_events; this view answers "what
-- is the latest we know", not "how much happened".
{{ config(materialized='view') }}

select
    event_id,
    event_type,
    action,
    created_at_utc,
    event_date,
    actor_id,
    repo_id,
    repo_name,
    org_id,
    is_bot_actor,
    is_pull_request_merged,
    'batch' as arrived_by
from {{ ref('int_events') }}

union all

select
    event_id,
    event_type,
    action,
    created_at_utc,
    event_date,
    actor_id,
    repo_id,
    repo_name,
    org_id,
    is_bot_actor,
    is_pull_request_merged,
    'stream' as arrived_by
from {{ ref('fact_stream_events') }}
where not is_in_batch
