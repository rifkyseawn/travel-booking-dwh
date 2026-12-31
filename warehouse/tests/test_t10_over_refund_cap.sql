-- T10 (OVER_REFUND): Cumulative successful refunds per payment_id must never exceed captured_cents.
with successful_by_payment as (
    select
        payment_id,
        sum(effective_refund_cents) as cumulative_refund_cents,
        count(*) as successful_refund_count
    from {{ ref('fact_refunds') }}
    where status = 'SUCCEEDED'
    group by payment_id
)
select
    s.payment_id,
    p.booking_id,
    p.captured_cents,
    s.cumulative_refund_cents,
    s.cumulative_refund_cents - p.captured_cents as overage_cents,
    'OVER_REFUND' as reason_code
from successful_by_payment s
join {{ ref('fact_payments') }} p
  on s.payment_id = p.payment_id
where s.cumulative_refund_cents > p.captured_cents
