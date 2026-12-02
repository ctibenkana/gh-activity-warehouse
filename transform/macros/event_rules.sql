{#- Rules shared by the batch and the stream staging models, so that an event
    is classified the same way whichever path it arrived by. -#}

{% macro is_bot_actor(events, bots) -%}
    coalesce({{ events }}.actor_login like '%[bot]' or {{ bots }}.actor_login is not null, false)
{%- endmacro %}

{#- GitHub reported a merge as action "closed" with merged = true until 2026,
    and as action "merged" since. Both are recognised. -#}
{% macro is_pull_request_merged(events) -%}
    {{ events }}.event_type = 'PullRequestEvent' and (
        coalesce({{ events }}.action = 'merged', false)
        or (
            coalesce({{ events }}.action = 'closed', false)
            and coalesce({{ events }}.payload ->> '$.pull_request.merged' = 'true', false)
        )
    )
{%- endmacro %}
