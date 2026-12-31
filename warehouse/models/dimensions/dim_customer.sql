with ordered_versions as (
    select
        customer_id,
        effective_from_utc as valid_from_utc,
        lead(effective_from_utc) over (
            partition by customer_id
            order by effective_from_utc asc
        ) as valid_to_utc,
        tier,
        home_market
    from {{ ref('src_customer_versions') }}
)
select
    {{ dimension_sk('dim_customer', ['customer_id', canonical_utc_ts('valid_from_utc')]) }} as customer_sk,
    customer_id,
    valid_from_utc,
    valid_to_utc,
    tier,
    home_market,
    valid_to_utc is null as is_current
from ordered_versions
order by customer_id asc, valid_from_utc asc
