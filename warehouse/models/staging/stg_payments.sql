with raw_rows as (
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
        payload_hash,
        parse_error
    from {{ source('raw', 'raw_payments') }}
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
    where feed = 'payments'
)
select
    r.batch_id || '|' || r.source_file || '|' || cast(r.source_row_number as varchar) as physical_pk,
    r.payment_id,
    r.booking_id,
    upper(trim(r.method)) as method,
    try_cast(r.attempted_at_utc as timestamptz) as attempted_at_utc,
    upper(trim(r.status)) as status,
    try_cast(r.requested_cents as bigint) as requested_cents,
    try_cast(r.captured_cents as bigint) as captured_cents,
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
