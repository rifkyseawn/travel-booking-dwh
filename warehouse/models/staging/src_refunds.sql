select
    refund_id,
    payment_id,
    requested_at_utc,
    resolved_at_utc,
    status,
    amount_cents,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_refunds') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
