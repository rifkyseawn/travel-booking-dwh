select
    event_id,
    booking_id,
    occurred_at_utc,
    event_type,
    sequence_no,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_booking_events') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
