-- One row per calendar day covered by the events.
with bounds as (

    select
        min(event_date) as first_date,
        max(event_date) as last_date
    from {{ ref('int_events') }}

),

days as (

    select cast(unnest(generate_series(first_date, last_date, interval 1 day)) as date) as date_key
    from bounds
    where first_date is not null

)

select
    date_key,
    year(date_key) as year,
    quarter(date_key) as quarter,
    month(date_key) as month,
    monthname(date_key) as month_name,
    weekofyear(date_key) as iso_week,
    cast(date_trunc('week', date_key) as date) as week_start,
    isodow(date_key) as day_of_week,
    dayname(date_key) as day_name,
    isodow(date_key) in (6, 7) as is_weekend
from days
