with raw_rows as (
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
        payload_hash,
        parse_error
    from {{ source('raw', 'raw_bookings') }}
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
    where feed = 'bookings'
)
select
    r.batch_id || '|' || r.source_file || '|' || cast(r.source_row_number as varchar) as physical_pk,
    r.booking_id,
    r.customer_id,
    r.flight_id,
    nullif(r.promo_id, '') as promo_id,
    try_cast(r.booked_at_utc as timestamptz) as booked_at_utc,
    try_cast(r.list_cents as bigint) as list_cents,
    try_cast(r.discount_cents as bigint) as discount_cents,
    try_cast(r.payable_cents as bigint) as payable_cents,
    upper(trim(r.currency)) as currency,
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
