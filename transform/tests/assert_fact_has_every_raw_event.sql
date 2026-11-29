-- Every event still in the raw layer must be in the fact table.
-- (The fact table also holds older events whose raw rows have been pruned.)
-- Returns the missing events, so the test fails if there are any.
select raw_events.event_id
from (select distinct event_id from {{ source('raw', 'events') }}) as raw_events
left join {{ ref('fact_events') }} as facts
    on raw_events.event_id = facts.event_id
where facts.event_id is null
