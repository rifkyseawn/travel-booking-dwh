-- T16: Reconcile total cents and counts across all business marts and base ledgers with zero tolerance.
with ledger as (
    select
        (select coalesce(sum(captured_cents), 0) from {{ ref('fact_payments') }} where status = 'SUCCEEDED') as paid_cents,
        (select coalesce(sum(effective_refund_cents), 0) from {{ ref('fact_refunds') }} where status = 'SUCCEEDED') as refund_cents,
        (select count(*) from {{ ref('fact_payments') }}) as attempt_count
),
cohort as (
    select
        coalesce(sum(paid_cents), 0) as paid_cents,
        coalesce(sum(refund_cents), 0) as refund_cents,
        coalesce(sum(net_cents), 0) as net_cents
    from {{ ref('mart_booking_cohort_daily') }}
),
cash as (
    select
        coalesce(sum(capture_cents), 0) as capture_cents,
        coalesce(sum(refund_cents), 0) as refund_cents,
        coalesce(sum(net_flow_cents), 0) as net_flow_cents
    from {{ ref('mart_cashflow_daily') }}
),
pay as (
    select
        coalesce(sum(attempt_count), 0) as attempt_count,
        coalesce(sum(captured_cents), 0) as captured_cents
    from {{ ref('mart_payment_daily') }}
),
impact as (
    select
        coalesce(sum(paid_cents), 0) as paid_cents,
        coalesce(sum(refund_cents), 0) as refund_cents
    from {{ ref('mart_refund_impact') }}
)
select 'mart_booking_cohort_daily' as target, c.net_cents as observed, l.paid_cents - l.refund_cents as expected
from cohort c cross join ledger l
where c.paid_cents != l.paid_cents or c.refund_cents != l.refund_cents or c.net_cents != (l.paid_cents - l.refund_cents)

union all

select 'mart_cashflow_daily' as target, k.net_flow_cents as observed, l.paid_cents - l.refund_cents as expected
from cash k cross join ledger l
where k.capture_cents != l.paid_cents or k.refund_cents != l.refund_cents or k.net_flow_cents != (l.paid_cents - l.refund_cents)

union all

select 'mart_payment_daily' as target, p.captured_cents as observed, l.paid_cents as expected
from pay p cross join ledger l
where p.captured_cents != l.paid_cents or p.attempt_count != l.attempt_count

union all

select 'mart_refund_impact' as target, i.paid_cents - i.refund_cents as observed, l.paid_cents - l.refund_cents as expected
from impact i cross join ledger l
where i.paid_cents != l.paid_cents or i.refund_cents != l.refund_cents
