-- Q3 Candidate: Scan day-partitioned Hive Parquet files for the exact same deterministic 7-day
-- transaction_date_utc window, schema, compression, and aggregation as q3_unpartitioned.sql.
select
    cast(transaction_date_utc as date) as transaction_date_utc,
    method,
    cast(coalesce(sum(capture_cents), 0) as bigint) as capture_cents,
    cast(coalesce(sum(refund_cents), 0) as bigint) as refund_cents,
    cast(coalesce(sum(capture_cents), 0) - coalesce(sum(refund_cents), 0) as bigint) as net_flow_cents,
    cast(coalesce(sum(successful_refund_count), 0) as bigint) as successful_refund_count,
    cast(coalesce(sum(resolution_seconds), 0) as bigint) as resolution_seconds
from read_parquet('{partitioned_glob}', hive_partitioning = true)
where cast(transaction_date_utc as date) >= date '{start_date}'
  and cast(transaction_date_utc as date) <= date '{end_date}'
group by
    cast(transaction_date_utc as date),
    method
order by
    cast(transaction_date_utc as date) asc,
    method asc
