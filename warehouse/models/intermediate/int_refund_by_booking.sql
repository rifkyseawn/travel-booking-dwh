select
    p.booking_id,
    cast(coalesce(sum(r.effective_refund_cents), 0) as bigint) as refund_cents,
    cast(count(*) as bigint) as refund_count,
    cast(coalesce(sum(r.resolution_seconds), 0) as bigint) as resolution_seconds
from {{ ref('fact_refunds') }} r
join {{ ref('fact_payments') }} p
    on r.payment_id = p.payment_id
where r.status = 'SUCCEEDED'
group by p.booking_id
