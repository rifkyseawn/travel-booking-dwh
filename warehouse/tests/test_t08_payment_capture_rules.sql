-- T08: Validate requested_cents == payable_cents, failed captured == 0, succeeded captured == payable, and <=1 success per booking.
with row_violations as (
    select
        p.payment_id as key_id,
        'PAYMENT_AMOUNT_MISMATCH' as violation_type,
        p.captured_cents as observed,
        b.payable_cents as expected
    from {{ ref('fact_payments') }} p
    join {{ ref('fact_bookings') }} b
      on p.booking_id = b.booking_id
    where p.requested_cents != b.payable_cents
       or (p.status = 'FAILED' and p.captured_cents != 0)
       or (p.status = 'SUCCEEDED' and p.captured_cents != b.payable_cents)
),
multi_success as (
    select
        booking_id as key_id,
        'MULTIPLE_SUCCEEDED_CAPTURES' as violation_type,
        count(*) as observed,
        cast(1 as bigint) as expected
    from {{ ref('fact_payments') }}
    where status = 'SUCCEEDED'
    group by booking_id
    having count(*) > 1
)
select * from row_violations
union all
select * from multi_success
