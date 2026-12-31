{{
    config(
        materialized='incremental',
        unique_key='booking_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with bookings as (
    select
        booking_id,
        customer_id,
        flight_id,
        promo_id,
        booked_at_utc,
        list_cents,
        discount_cents,
        payable_cents,
        currency
    from {{ ref('src_bookings') }} as b
    {{ impacted_key_filter('bookings', 'b.booking_id') }}
)
select
    b.booking_id,
    b.customer_id,
    b.flight_id,
    b.promo_id,
    b.booked_at_utc,
    b.list_cents,
    b.discount_cents,
    b.payable_cents,
    b.currency,
    {{ utc_date('b.booked_at_utc') }} as booking_date_utc,
    c.customer_sk,
    p.promo_sk
from bookings b
left join {{ ref('dim_customer') }} c
    on b.customer_id = c.customer_id
   and b.booked_at_utc >= c.valid_from_utc
   and (c.valid_to_utc is null or b.booked_at_utc < c.valid_to_utc)
left join {{ ref('dim_promotion') }} p
    on coalesce(b.promo_id, 'NO_PROMO') = p.promo_id
