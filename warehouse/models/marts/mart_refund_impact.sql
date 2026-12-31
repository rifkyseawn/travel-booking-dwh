{{
    config(
        materialized='incremental' if var('mart_strategy', 'p0_full') == 'p1_partition_replace' else 'table',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ impacted_key_cleanup('bookings', 'booking_id') }}"
    )
}}

select
    b.booking_id,
    b.customer_id,
    b.flight_id,
    b.booking_date_utc,
    f.flight_date_local,
    f.origin,
    f.destination,
    f.airline_code,
    f.outcome,
    e.paid_cents,
    e.refund_cents,
    e.has_refund
from {{ ref('int_booking_economics') }} e
join {{ ref('fact_bookings') }} b
    on e.booking_id = b.booking_id
join {{ ref('fact_flight_operations') }} f
    on b.flight_id = f.flight_id
where e.paid_flag
    {{ impacted_mart_key_filter('bookings', 'e.booking_id', 'and') }}
order by b.booking_id asc
