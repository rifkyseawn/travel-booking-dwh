with real_promos as (
    select
        promo_id,
        promo_code,
        valid_from_utc,
        valid_to_utc
    from {{ ref('src_promotions') }}
),
sentinel as (
    select
        'NO_PROMO' as promo_id,
        'NO_PROMO' as promo_code,
        cast(null as timestamptz) as valid_from_utc,
        cast(null as timestamptz) as valid_to_utc
),
combined as (
    select * from real_promos
    union all
    select * from sentinel
)
select
    {{ dimension_sk('dim_promotion', ['promo_id']) }} as promo_sk,
    promo_id,
    promo_code,
    valid_from_utc,
    valid_to_utc
from combined
order by promo_id asc
