-- The daily summary must account for every fact row, and have one row per
-- repository per day.
with summary as (
    select
        sum(events) as events,
        count(*) as row_count,
        count(distinct (repo_id, date_key)) as distinct_keys
    from {{ ref('repo_daily_activity') }}
),

facts as (
    select count(*) as events from {{ ref('fact_events') }}
)

select summary.*, facts.events as fact_events
from summary
cross join facts
where
    coalesce(summary.events, 0) <> facts.events
    or summary.row_count <> summary.distinct_keys
