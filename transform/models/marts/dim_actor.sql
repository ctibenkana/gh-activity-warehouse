-- One row per GitHub account that appears in the events.
-- Logins can change; the most recent one is kept. History of logins is not.
select
    actor_id,
    arg_max(actor_login, created_at_utc) as actor_login,
    bool_or(is_bot_actor) as is_bot,
    min(created_at_utc) as first_seen_at,
    max(created_at_utc) as last_seen_at
from {{ ref('stg_events') }}
group by actor_id
