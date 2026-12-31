-- Q3 Baseline: Scan all unpartitioned signed-movement Parquet files for a deterministic 7-day
-- transaction_date_utc window (same compression, schema, sort policy, and predicate as q3_partitioned.sql).
select
    transaction_date_utc,
    method,
    cast(coalesce(sum(capture_cents), 0) as bigint) as capture_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(capture_cents), 0) - coalesce(sum(refund_cents), 0) as bigint) as net_flow_cents,
    cast(coalesce(sum(successful_refund_count), 0) as bigint) as successful_refund_count,
    cast(coalesce(sum(resolution_seconds), 0) as bigint) as resolution_seconds
from read_parquet('{unpartitioned_glob}')
where transaction_date_utc >= date '{start_date}'
  and transaction_date_utc <= date '{end_date}'
group by
    transaction_date_utc,
    method
order by
    transaction_date_utc asc,
    method asc
