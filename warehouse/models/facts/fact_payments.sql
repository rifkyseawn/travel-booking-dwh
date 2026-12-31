{{
    config(
        materialized='incremental',
        unique_key='payment_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with payments as (
    select
        payment_id,
        booking_id,
        method,
        attempted_at_utc,
        status,
        requested_cents,
        captured_cents
    from {{ ref('src_payments') }} as p
    {{ impacted_key_filter('payments', 'p.payment_id') }}
)
select
    p.payment_id,
    p.booking_id,
    p.method,
    p.attempted_at_utc,
    p.status,
    p.requested_cents,
    p.captured_cents,
    {{ utc_date('p.attempted_at_utc') }} as attempt_date_utc,
    m.method_sk
from payments p
left join {{ ref('dim_payment_method') }} m
    on p.method = m.method
