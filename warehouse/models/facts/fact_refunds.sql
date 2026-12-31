{{
    config(
        materialized='incremental',
        unique_key='refund_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with refunds as (
    select
        refund_id,
        payment_id,
        requested_at_utc,
        resolved_at_utc,
        status,
        amount_cents
    from {{ ref('src_refunds') }} as r
    {{ impacted_key_filter('refunds', 'r.refund_id') }}
)
select
    r.refund_id,
    r.payment_id,
    r.requested_at_utc,
    r.resolved_at_utc,
    r.status,
    r.amount_cents,
    {{ utc_date('r.requested_at_utc') }} as request_date_utc,
    {{ utc_date('r.resolved_at_utc') }} as resolution_date_utc,
    case
        when r.status = 'SUCCEEDED' then r.amount_cents
        else cast(0 as bigint)
    end as effective_refund_cents,
    cast(datediff('second', r.requested_at_utc, r.resolved_at_utc) as bigint) as resolution_seconds
from refunds r
