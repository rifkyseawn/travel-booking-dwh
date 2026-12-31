{{
    config(
        materialized='incremental' if var('mart_strategy', 'p0_full') == 'p1_partition_replace' else 'table',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ impacted_day_partition_cleanup('cohort_days', 'booking_date_utc') }}"
    )
}}

select
    b.booking_date_utc,
    f.origin,
    f.destination,
    f.airline_code,
    cast(count(*) as bigint) as booking_count,
    {{ bool_count('e.paid_flag') }} as paid_count,
    cast(coalesce(sum(e.paid_cents), 0) as bigint) as paid_cents,
    cast(coalesce(sum(e.refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(e.net_cents), 0) as bigint) as net_cents,
    {{ bool_count('e.paid_flag and e.has_refund') }} as refunded_paid_count
from {{ ref('fact_bookings') }} b
join {{ ref('int_booking_economics') }} e
    on b.booking_id = e.booking_id
join {{ ref('fact_flight_operations') }} f
    on b.flight_id = f.flight_id
{{ impacted_day_partition_filter('cohort_days', 'b.booking_date_utc', 'where') }}
group by
    b.booking_date_utc,
    f.origin,
    f.destination,
    f.airline_code
order by
    b.booking_date_utc asc,
    f.origin asc,
    f.destination asc,
    f.airline_code asc
