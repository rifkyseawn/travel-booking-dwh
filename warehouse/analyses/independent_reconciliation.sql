-- Reviewer-facing reconciliation summary comparing atomic facts, booking economics, and all serving marts.
select
    'fact_payments_succeeded' as relation_name,
    cast(coalesce(sum(captured_cents), 0) as bigint) as paid_cents,
    cast(null as bigint) as refund_cents,
    cast(null as bigint) as net_cents
from {{ ref('fact_payments') }}
where status = 'SUCCEEDED'

union all

select
    'fact_refunds_succeeded' as relation_name,
    cast(null as bigint) as paid_cents,
    cast(coalesce(sum(effective_refund_cents), 0) as bigint) as refund_cents,
    cast(null as bigint) as net_cents
from {{ ref('fact_refunds') }}
where status = 'SUCCEEDED'

union all

select
    'int_booking_economics' as relation_name,
    cast(coalesce(sum(paid_cents), 0) as bigint) as paid_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(net_cents), 0) as bigint) as net_cents
from {{ ref('int_booking_economics') }}

union all

select
    'mart_booking_cohort_daily' as relation_name,
    cast(coalesce(sum(paid_cents), 0) as bigint) as paid_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(net_cents), 0) as bigint) as net_cents
from {{ ref('mart_booking_cohort_daily') }}

union all

select
    'mart_cashflow_daily' as relation_name,
    cast(coalesce(sum(capture_cents), 0) as bigint) as paid_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(net_flow_cents), 0) as bigint) as net_cents
from {{ ref('mart_cashflow_daily') }}

union all

select
    'mart_refund_impact' as relation_name,
    cast(coalesce(sum(paid_cents), 0) as bigint) as paid_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(paid_cents - refund_cents), 0) as bigint) as net_cents
from {{ ref('mart_refund_impact') }}
