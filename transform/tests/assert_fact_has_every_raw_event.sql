-- Every distinct event in the raw layer must reach the fact table, once.
-- Returns a row (and fails) when the two counts differ.
with raw_events as (
    select count(distinct event_id) as events from {{ source('raw', 'events') }}
),

facts as (
    select count(*) as events from {{ ref('fact_events') }}
)

select
    raw_events.events as raw_events,
    facts.events as fact_events
from raw_events
cross join facts
where raw_events.events <> facts.events
