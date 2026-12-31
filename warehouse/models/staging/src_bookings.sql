select
    booking_id,
    customer_id,
    flight_id,
    promo_id,
    booked_at_utc,
    list_cents,
    discount_cents,
    payable_cents,
    currency,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_bookings') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
