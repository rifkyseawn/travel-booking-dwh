-- T12: Verify dim_customer SCD2 intervals have no overlaps/inversions and exactly one open current version per customer.
with inverted_or_bad as (
    select
        customer_id,
        'INVERTED_OR_INVALID_INTERVAL' as violation_type,
        cast(valid_from_utc as varchar) as observed
    from {{ ref('dim_customer') }}
    where (valid_to_utc is not null and valid_to_utc <= valid_from_utc)
       or (is_current and valid_to_utc is not null)
       or (not is_current and valid_to_utc is null)
),
current_counts as (
    select
        customer_id,
        'INVALID_CURRENT_VERSION_COUNT' as violation_type,
        cast(sum(case when is_current then 1 else 0 end) as varchar) as observed
    from {{ ref('dim_customer') }}
    group by customer_id
    having sum(case when is_current then 1 else 0 end) != 1
),
overlapping_versions as (
    select
        a.customer_id,
        'OVERLAPPING_VERSIONS' as violation_type,
        a.customer_sk || '|' || b.customer_sk as observed
    from {{ ref('dim_customer') }} a
    join {{ ref('dim_customer') }} b
      on a.customer_id = b.customer_id
     and a.customer_sk != b.customer_sk
     and a.valid_from_utc < coalesce(b.valid_to_utc, timestamptz '9999-12-31 23:59:59+00')
     and b.valid_from_utc < coalesce(a.valid_to_utc, timestamptz '9999-12-31 23:59:59+00')
)
select * from inverted_or_bad
union all
select * from current_counts
union all
select * from overlapping_versions
