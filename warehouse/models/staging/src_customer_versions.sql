select
    cast(to_json([customer_id, {{ canonical_utc_ts('effective_from_utc') }}]) as varchar) as customer_version_pk,
    customer_id,
    effective_from_utc,
    tier,
    home_market,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_customer_versions') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
