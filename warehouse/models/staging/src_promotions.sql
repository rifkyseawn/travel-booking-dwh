select
    promo_id,
    promo_code,
    valid_from_utc,
    valid_to_utc,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_promotions') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
