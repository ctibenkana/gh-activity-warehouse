-- One row per repository per day: what happened there.
select
    repo_id,
    date_key,
    count(*) as events,
    count(distinct actor_id) as actors,
    count(distinct actor_id) filter (where not is_bot_actor) as human_actors,
    count(*) filter (where event_type = 'WatchEvent') as stars,
    count(*) filter (where event_type = 'ForkEvent') as forks,
    count(*) filter (where event_type = 'PushEvent') as pushes,
    count(*) filter (where event_type = 'PullRequestEvent' and action = 'opened')
        as pull_requests_opened,
    count(*) filter (where is_pull_request_merged) as pull_requests_merged,
    count(*) filter (where event_type = 'IssuesEvent' and action = 'opened') as issues_opened,
    count(*) filter (
        where event_type in (
            'IssueCommentEvent', 'PullRequestReviewCommentEvent', 'CommitCommentEvent'
        )
    ) as comments,
    count(*) filter (where event_type = 'ReleaseEvent') as releases
from {{ ref('fact_events') }}
group by repo_id, date_key
