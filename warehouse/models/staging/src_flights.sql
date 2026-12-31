select
    flight_id,
    flight_date_local,
    airline_code,
    flight_no,
    origin,
    destination,
    scheduled_dep_hhmm,
    cancelled,
    diverted,
    arr_delay_min,
    arr_del15,
    source_system,
    batch_id,
    source_file,
    source_row_number,
    ingested_at_utc,
    received_at_utc,
    payload_hash
from {{ ref('stg_flights') }}
where disposition = 'ACCEPTED'
  and parse_error is null
  and payload_hash is not null
