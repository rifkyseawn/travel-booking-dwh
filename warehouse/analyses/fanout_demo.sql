-- Fan-out demonstration and equal-amount SUM(DISTINCT) counterexample.
-- Intentionally kept EXCLUSIVELY under warehouse/analyses/ and NEVER referenced by production models or dashboard KPIs.
-- On Golden B:
--   * Direct booking -> succeeded payment LEFT JOIN succeeded refund duplicates P2 (10000 cents) across R1 and R3 -> 60000 cents (WRONG).
--   * Pre-aggregated int_capture_by_booking -> 50000 cents (CORRECT).
-- On the T18 equal-amount pair (two distinct 10000-cent captures):
--   * SUM(DISTINCT captured_cents) collapses two legitimate payments into 10000 cents (WRONG).
--   * Pre-aggregated int_capture_by_booking preserves both -> 20000 cents (CORRECT).

with bad_left_join as (
    select
        cast(coalesce(sum(p.captured_cents), 0) as bigint) as bad_left_join_capture_cents,
        cast(coalesce(sum(distinct p.captured_cents), 0) as bigint) as incorrect_sum_distinct_capture_cents
    from {{ ref('fact_bookings') }} b
    join {{ ref('fact_payments') }} p
        on b.booking_id = p.booking_id
       and p.status = 'SUCCEEDED'
    left join {{ ref('fact_refunds') }} r
        on p.payment_id = r.payment_id
       and r.status = 'SUCCEEDED'
),
correct_rollup as (
    select
        cast(coalesce(sum(paid_cents), 0) as bigint) as correct_capture_cents,
        cast(coalesce(sum(refund_cents), 0) as bigint) as correct_refund_cents,
        cast(coalesce(sum(net_cents), 0) as bigint) as correct_net_cents
    from {{ ref('int_booking_economics') }}
)
select
    bad.bad_left_join_capture_cents,
    bad.incorrect_sum_distinct_capture_cents,
    ok.correct_capture_cents,
    bad.bad_left_join_capture_cents - ok.correct_capture_cents as inflation_cents,
    ok.correct_refund_cents,
    ok.correct_net_cents
from bad_left_join bad
cross join correct_rollup ok
