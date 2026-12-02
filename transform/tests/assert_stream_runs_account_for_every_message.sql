-- Every message a consumer run read must be in exactly one of the four counts.
select *
from {{ ref('stream_sessions') }}
where messages <> already_applied + events_stored + duplicates + dead_letters
