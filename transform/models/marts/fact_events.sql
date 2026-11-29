-- One row per GitHub event, with keys to the dimensions.
select
    events.event_id,
    events.event_type,
    events.action,
    events.created_at_utc,
    events.event_date as date_key,
    events.actor_id,
    repositories.repository_key,
    events.repo_id,
    events.org_id,
    events.is_bot_actor,
    events.is_pull_request_merged
from {{ ref('stg_events') }} as events
inner join {{ ref('dim_repository') }} as repositories
    on
        events.repo_id = repositories.repo_id
        and events.created_at_utc >= repositories.valid_from
        and (repositories.valid_to is null or events.created_at_utc < repositories.valid_to)
