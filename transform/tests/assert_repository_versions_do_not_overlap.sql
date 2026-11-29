-- For one repository, each version must end exactly where the next begins,
-- and exactly one version must be current.
with ordered as (

    select
        repo_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by repo_id order by valid_from) as next_valid_from
    from {{ ref('dim_repository') }}

),

broken_chain as (
    select repo_id
    from ordered
    where valid_to is distinct from next_valid_from
),

wrong_current_count as (
    select repo_id
    from {{ ref('dim_repository') }}
    group by repo_id
    having count(*) filter (where is_current) <> 1
)

select repo_id from broken_chain
union all
select repo_id from wrong_current_count
