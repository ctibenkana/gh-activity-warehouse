-- The 100 repositories that gained the most stars in each week, with the
-- change against the week before. Weeks start on Monday (UTC).
with weekly as (

    select
        activity.repo_id,
        dates.week_start,
        sum(activity.stars) as stars,
        sum(activity.forks) as forks,
        sum(activity.events) as events
    from {{ ref('repo_daily_activity') }} as activity
    inner join {{ ref('dim_date') }} as dates
        on activity.date_key = dates.date_key
    group by activity.repo_id, dates.week_start

),

compared as (

    select
        weekly.*,
        coalesce(previous.stars, 0) as stars_previous_week
    from weekly
    left join weekly as previous
        on
            weekly.repo_id = previous.repo_id
            and weekly.week_start = previous.week_start + interval 7 day

),

ranked as (

    select
        *,
        row_number() over (
            partition by week_start
            order by stars desc, repo_id
        ) as star_rank
    from compared
    where stars > 0

)

select
    ranked.week_start,
    ranked.star_rank,
    ranked.repo_id,
    repositories.repo_name,
    ranked.stars,
    ranked.stars_previous_week,
    ranked.stars - ranked.stars_previous_week as stars_change,
    ranked.forks,
    ranked.events
from ranked
inner join {{ ref('dim_repository') }} as repositories
    on ranked.repo_id = repositories.repo_id and repositories.is_current
where ranked.star_rank <= 100
