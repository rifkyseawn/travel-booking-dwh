-- T11: Validate attempt >= booking, refund requested strictly after successful payment, and resolved >= requested.
with bad_attempts as (
    select
        p.payment_id as key_id,
        'ATTEMPT_BEFORE_BOOKING' as violation_type,
        cast(p.attempted_at_utc as varchar) as observed,
        cast(b.booked_at_utc as varchar) as expected
    from {{ ref('fact_payments') }} p
    join {{ ref('fact_bookings') }} b
      on p.booking_id = b.booking_id
    where p.attempted_at_utc < b.booked_at_utc
),
bad_refund_req as (
    select
        r.refund_id as key_id,
        'REFUND_REQUEST_NOT_AFTER_CAPTURE' as violation_type,
        cast(r.requested_at_utc as varchar) as observed,
        cast(p.attempted_at_utc as varchar) as expected
    from {{ ref('fact_refunds') }} r
    join {{ ref('fact_payments') }} p
      on r.payment_id = p.payment_id
    where r.requested_at_utc <= p.attempted_at_utc
),
bad_refund_res as (
    select
        r.refund_id as key_id,
        'REFUND_RESOLVED_BEFORE_REQUESTED' as violation_type,
        cast(r.resolved_at_utc as varchar) as observed,
        cast(r.requested_at_utc as varchar) as expected
    from {{ ref('fact_refunds') }} r
    where r.resolved_at_utc < r.requested_at_utc
       or r.resolution_seconds < 0
)
select * from bad_attempts
union all
select * from bad_refund_req
union all
select * from bad_refund_res
