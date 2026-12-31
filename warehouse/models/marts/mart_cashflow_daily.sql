{{
    config(
        materialized='incremental' if var('mart_strategy', 'p0_full') == 'p1_partition_replace' else 'table',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ impacted_day_partition_cleanup('cashflow_days', 'transaction_date_utc') }}"
    )
}}

with capture_movements as (
    select
        attempt_date_utc as transaction_date_utc,
        method,
        captured_cents as capture_cents,
        cast(0 as bigint) as refund_cents,
        cast(0 as bigint) as successful_refund_count,
        cast(0 as bigint) as resolution_seconds
    from {{ ref('fact_payments') }}
    where status = 'SUCCEEDED'
        {{ impacted_day_partition_filter('cashflow_days', 'attempt_date_utc', 'and') }}
),
refund_movements as (
    select
        r.resolution_date_utc as transaction_date_utc,
        p.method,
        cast(0 as bigint) as capture_cents,
        r.effective_refund_cents as refund_cents,
        cast(1 as bigint) as successful_refund_count,
        r.resolution_seconds
    from {{ ref('fact_refunds') }} r
    join {{ ref('fact_payments') }} p
        on r.payment_id = p.payment_id
    where r.status = 'SUCCEEDED'
        {{ impacted_day_partition_filter('cashflow_days', 'r.resolution_date_utc', 'and') }}
),
all_movements as (
    select * from capture_movements
    union all
    select * from refund_movements
)
select
    transaction_date_utc,
    method,
    cast(coalesce(sum(capture_cents), 0) as bigint) as capture_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(capture_cents), 0) - coalesce(sum(refund_cents), 0) as bigint) as net_flow_cents,
    cast(coalesce(sum(successful_refund_count), 0) as bigint) as successful_refund_count,
    cast(coalesce(sum(resolution_seconds), 0) as bigint) as resolution_seconds
from all_movements
group by
    transaction_date_utc,
    method
order by
    transaction_date_utc asc,
    method asc
