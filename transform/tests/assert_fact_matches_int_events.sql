-- The fact table must have exactly one row per event in int_events:
-- the join to dim_repository must neither drop nor multiply events.
with counts as (
    select
        (select count(*) from {{ ref('int_events') }}) as int_events,
        (select count(*) from {{ ref('fact_events') }}) as fact_events
)

select * from counts where int_events <> fact_events
