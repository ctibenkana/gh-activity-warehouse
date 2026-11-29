-- One row per version of a repository: a new version starts whenever the
-- repository's name changes (a rename or a transfer to another owner).
--
-- Facts point at the version that was current when the event happened, so
-- activity before a rename stays attached to the old name.
with observed as (

    select
        repo_id,
        repo_name,
        created_at_utc,
        lag(repo_name) over (
            partition by repo_id
            order by created_at_utc, event_id
        ) as previous_name
    from {{ ref('stg_events') }}

),

name_changes as (

    -- Keep only the events where the name differs from the one before.
    -- If a repository shows two names within the same second, the later one wins.
    select
        repo_id,
        created_at_utc as valid_from,
        arg_max(repo_name, created_at_utc) as repo_name
    from observed
    where previous_name is null or previous_name <> repo_name
    group by repo_id, created_at_utc

),

versions as (

    select
        repo_id,
        repo_name,
        valid_from,
        lead(valid_from) over (partition by repo_id order by valid_from) as valid_to,
        row_number() over (partition by repo_id order by valid_from) as version_number
    from name_changes

)

select
    md5(cast(repo_id as varchar) || '|' || cast(version_number as varchar)) as repository_key,
    repo_id,
    repo_name,
    split_part(repo_name, '/', 1) as owner_login,
    split_part(repo_name, '/', 2) as repository_name,
    version_number,
    valid_from,
    valid_to,
    valid_to is null as is_current
from versions
