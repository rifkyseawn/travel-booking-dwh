-- Reviewer drill query: trace daily cashflow movements (positive captures and negative resolved refunds) with receipt clocks.
select
    p.attempt_date_utc as transaction_date_utc,
    'CAPTURE' as movement_kind,
    p.payment_id as movement_id,
    p.booking_id,
    p.method,
    p.captured_cents as signed_cents,
    p.attempted_at_utc as event_at_utc,
    sp.received_at_utc as received_at_utc
from {{ ref('fact_payments') }} p
join {{ ref('src_payments') }} sp on p.payment_id = sp.payment_id
where p.status = 'SUCCEEDED'

union all

select
    r.resolution_date_utc as transaction_date_utc,
    'REFUND' as movement_kind,
    r.refund_id as movement_id,
    p.booking_id,
    p.method,
    -r.effective_refund_cents as signed_cents,
    r.resolved_at_utc as event_at_utc,
    sr.received_at_utc as received_at_utc
from {{ ref('fact_refunds') }} r
join {{ ref('fact_payments') }} p on r.payment_id = p.payment_id
join {{ ref('src_refunds') }} sr on r.refund_id = sr.refund_id
where r.status = 'SUCCEEDED'
order by transaction_date_utc asc, movement_kind asc, movement_id asc
