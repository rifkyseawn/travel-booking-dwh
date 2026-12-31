with raw_rows as (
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
        payload_hash,
        parse_error
    from {{ source('raw', 'raw_promotions') }}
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
    where feed = 'promotions'
)
select
    r.batch_id || '|' || r.source_file || '|' || cast(r.source_row_number as varchar) as physical_pk,
    r.promo_id,
    upper(trim(r.promo_code)) as promo_code,
    try_cast(r.valid_from_utc as timestamptz) as valid_from_utc,
    try_cast(r.valid_to_utc as timestamptz) as valid_to_utc,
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
