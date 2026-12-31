with raw_rows as (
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
        payload_hash,
        parse_error
    from {{ source('raw', 'raw_flights') }}
),
dispositions as (
    select
        batch_id,
        source_file,
        source_row_number,
        disposition,
        reason_code,
        winner_locator
    from {{ source('raw', 'raw_dispositions') }}
    where feed = 'flights'
)
select
    r.batch_id || '|' || r.source_file || '|' || cast(r.source_row_number as varchar) as physical_pk,
    r.flight_id,
    try_cast(r.flight_date_local as date) as flight_date_local,
    upper(trim(r.airline_code)) as airline_code,
    trim(r.flight_no) as flight_no,
    upper(trim(r.origin)) as origin,
    upper(trim(r.destination)) as destination,
    trim(r.scheduled_dep_hhmm) as scheduled_dep_hhmm,
    try_cast(r.cancelled as boolean) as cancelled,
    try_cast(r.diverted as boolean) as diverted,
    try_cast(r.arr_delay_min as integer) as arr_delay_min,
    try_cast(r.arr_del15 as boolean) as arr_del15,
    r.source_system,
    r.batch_id,
    r.source_file,
    r.source_row_number,
    r.ingested_at_utc,
    r.received_at_utc,
    r.payload_hash,
    r.parse_error,
    d.disposition,
    d.reason_code,
    d.winner_locator
from raw_rows r
left join dispositions d
    on r.batch_id = d.batch_id
    and r.source_file = d.source_file
    and r.source_row_number = d.source_row_number
