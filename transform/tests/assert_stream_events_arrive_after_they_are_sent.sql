-- A message cannot be stored before it was produced. A negative value would
-- mean the clocks or the time zone handling are wrong. One second of tolerance
-- covers the producer's and the consumer's clocks differing slightly.
select event_id, seconds_in_pipeline
from {{ ref('fact_stream_events') }}
where seconds_in_pipeline < -1
