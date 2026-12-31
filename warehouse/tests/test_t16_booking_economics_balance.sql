-- T16: Verify 1:1 booking spine preservation and zero-cent financial balance across facts and int_booking_economics.
with econ_totals as (
    select
        count(*) as econ_bookings,
        coalesce(sum(paid_cents), 0) as econ_paid,
        coalesce(sum(refund_cents), 0) as econ_refund,
        coalesce(sum(net_cents), 0) as econ_net
    from {{ ref('int_booking_economics') }}
),
fact_totals as (
    select
        (select count(*) from {{ ref('fact_bookings') }}) as fact_bookings,
        (select coalesce(sum(captured_cents), 0) from {{ ref('fact_payments') }} where status = 'SUCCEEDED') as fact_paid,
        (select coalesce(sum(effective_refund_cents), 0) from {{ ref('fact_refunds') }} where status = 'SUCCEEDED') as fact_refund
),
row_mismatch as (
    select
        booking_id as key_id,
        'ROW_NET_MISMATCH' as violation_type,
        net_cents as observed,
        paid_cents - refund_cents as expected
    from {{ ref('int_booking_economics') }}
    where net_cents != paid_cents - refund_cents
),
total_mismatch as (
    select
        'PORTFOLIO' as key_id,
        'TOTAL_MISMATCH' as violation_type,
        e.econ_net as observed,
        f.fact_paid - f.fact_refund as expected
    from econ_totals e
    cross join fact_totals f
    where e.econ_bookings != f.fact_bookings
       or e.econ_paid != f.fact_paid
       or e.econ_refund != f.fact_refund
       or e.econ_net != (f.fact_paid - f.fact_refund)
)
select * from row_mismatch
union all
select * from total_mismatch
