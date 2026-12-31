select
    payment_id,
    booking_id,
    method,
    attempted_at_utc,
    status,
    requested_cents,
    captured_cents,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_payments') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
