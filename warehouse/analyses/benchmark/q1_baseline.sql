-- Q1 Baseline: Correct booking-cohort aggregation from atomic facts with separate pre-aggregated
-- payment capture and refund CTEs (never summing captured money after a many-side join).
with capture_by_booking as (
    select
        booking_id,
        cast(coalesce(sum(case when status = 'SUCCEEDED' then captured_cents else 0 end), 0) as bigint) as paid_cents,
        cast(sum(case when status = 'SUCCEEDED' then 1 else 0 end) as bigint) as success_count
    from facts.fact_payments
    group by booking_id
),
refund_by_booking as (
    select
        p.booking_id,
        cast(coalesce(sum(r.effective_refund_cents), 0) as bigint) as refund_cents,
        cast(count(*) as bigint) as refund_count
    from facts.fact_refunds r
    join facts.fact_payments p
        on r.payment_id = p.payment_id
    where r.status = 'SUCCEEDED'
    group by p.booking_id
)
select
    b.booking_date_utc,
    f.origin,
    f.destination,
    f.airline_code,
    cast(count(*) as bigint) as booking_count,
    cast(sum(case when coalesce(c.success_count, 0) = 1 then 1 else 0 end) as bigint) as paid_count,
    cast(coalesce(sum(coalesce(c.paid_cents, 0)), 0) as bigint) as paid_cents,
    cast(coalesce(sum(coalesce(r.refund_cents, 0)), 0) as bigint) as refund_cents,
    cast(coalesce(sum(coalesce(c.paid_cents, 0) - coalesce(r.refund_cents, 0)), 0) as bigint) as net_cents,
    cast(sum(case when coalesce(c.success_count, 0) = 1 and coalesce(r.refund_count, 0) > 0 then 1 else 0 end) as bigint) as refunded_paid_count
from facts.fact_bookings b
join facts.fact_flight_operations f
    on b.flight_id = f.flight_id
left join capture_by_booking c
    on b.booking_id = c.booking_id
left join refund_by_booking r
    on b.booking_id = r.booking_id
where b.booking_date_utc >= date '{start_date}'
  and b.booking_date_utc <= date '{end_date}'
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
