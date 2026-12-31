{{
    config(
        materialized='incremental' if var('mart_strategy', 'p0_full') == 'p1_partition_replace' else 'table',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ impacted_day_partition_cleanup('payment_days', 'attempt_date_utc') }}"
    )
}}

select
    attempt_date_utc,
    method,
    cast(count(*) as bigint) as attempt_count,
    cast(sum(case when status = 'SUCCEEDED' then 1 else 0 end) as bigint) as success_count,
    cast(sum(case when status = 'FAILED' then 1 else 0 end) as bigint) as failed_count,
    cast(coalesce(sum(case when status = 'SUCCEEDED' then captured_cents else 0 end), 0) as bigint) as captured_cents
from {{ ref('fact_payments') }}
{{ impacted_day_partition_filter('payment_days', 'attempt_date_utc', 'where') }}
group by
    attempt_date_utc,
    method
order by
    attempt_date_utc asc,
    method asc
