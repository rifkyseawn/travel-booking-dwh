with raw_rows as (
    select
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
        payload_hash,
        parse_error
    from {{ source('raw', 'raw_customer_versions') }}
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
    where feed = 'customer_versions'
)
select
    r.batch_id || '|' || r.source_file || '|' || cast(r.source_row_number as varchar) as physical_pk,
    r.customer_id,
    try_cast(r.effective_from_utc as timestamptz) as effective_from_utc,
    upper(trim(r.tier)) as tier,
    upper(trim(r.home_market)) as home_market,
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
