-- T09: Validate positive refund amounts, succeeded parent payment, and effective_refund_cents mapping.
select
    r.refund_id,
    r.payment_id,
    r.status as refund_status,
    p.status as payment_status,
    r.amount_cents,
    r.effective_refund_cents
from {{ ref('fact_refunds') }} r
left join {{ ref('fact_payments') }} p
  on r.payment_id = p.payment_id
where r.amount_cents <= 0
   or p.payment_id is null
   or p.status != 'SUCCEEDED'
   or (r.status = 'FAILED' and r.effective_refund_cents != 0)
   or (r.status = 'SUCCEEDED' and r.effective_refund_cents != r.amount_cents)
