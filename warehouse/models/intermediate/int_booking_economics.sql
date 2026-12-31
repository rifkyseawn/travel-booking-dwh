{{
    config(
        materialized='incremental',
        unique_key='booking_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with booking_spine as (
    select booking_id
    from {{ ref('fact_bookings') }} as b
    {{ impacted_key_filter('bookings', 'b.booking_id') }}
),
ranked_events as (
    select
        e.booking_id,
        e.event_type,
        row_number() over (
            partition by e.booking_id
            order by e.occurred_at_utc desc, e.sequence_no desc
        ) as rn
    from {{ ref('fact_booking_status_events') }} e
    join booking_spine bs
      on e.booking_id = bs.booking_id
),
final_event as (
    select
        booking_id,
        event_type as last_event_type
    from ranked_events
    where rn = 1
)
select
    b.booking_id,
    coalesce(c.paid_cents, cast(0 as bigint)) as paid_cents,
    coalesce(r.refund_cents, cast(0 as bigint)) as refund_cents,
    coalesce(c.paid_cents, cast(0 as bigint)) - coalesce(r.refund_cents, cast(0 as bigint)) as net_cents,
    coalesce(c.attempt_count, cast(0 as bigint)) as attempt_count,
    coalesce(c.success_count, cast(0 as bigint)) as success_count,
    coalesce(r.refund_count, cast(0 as bigint)) as refund_count,
    coalesce(r.resolution_seconds, cast(0 as bigint)) as resolution_seconds,
    (coalesce(c.success_count, cast(0 as bigint)) = 1) as paid_flag,
    (coalesce(r.refund_count, cast(0 as bigint)) > 0) as has_refund,
    fe.last_event_type
from booking_spine b
left join {{ ref('int_capture_by_booking') }} c
    on b.booking_id = c.booking_id
left join {{ ref('int_refund_by_booking') }} r
    on b.booking_id = r.booking_id
left join final_event fe
    on b.booking_id = fe.booking_id
