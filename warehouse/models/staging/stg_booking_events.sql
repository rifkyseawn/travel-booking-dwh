with raw_rows as (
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
        payload_hash,
        parse_error
    from {{ source('raw', 'raw_booking_events') }}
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
    where feed = 'booking_events'
)
select
    r.batch_id || '|' || r.source_file || '|' || cast(r.source_row_number as varchar) as physical_pk,
    r.event_id,
    r.booking_id,
    try_cast(r.occurred_at_utc as timestamptz) as occurred_at_utc,
    upper(trim(r.event_type)) as event_type,
    try_cast(r.sequence_no as integer) as sequence_no,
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
