-- T13: Verify promotion validity bounds, NO_PROMO sentinel integrity, and exact booking promo coverage.
with bad_promos as (
    select
        promo_id as key_id,
        'INVALID_PROMO_BOUNDS' as violation_type
    from {{ ref('dim_promotion') }}
    where (
        promo_id = 'NO_PROMO'
        and (promo_code != 'NO_PROMO' or valid_from_utc is not null or valid_to_utc is not null)
    )
    or (
        promo_id != 'NO_PROMO'
        and (valid_from_utc is null or valid_to_utc is null or valid_to_utc <= valid_from_utc)
    )
),
null_promo_with_discount as (
    select
        booking_id as key_id,
        'DISCOUNT_WITHOUT_PROMO' as violation_type
    from {{ ref('src_bookings') }}
    where promo_id is null
      and discount_cents != 0
),
real_promo_matches as (
    select
        b.booking_id as key_id,
        count(p.promo_sk) as matched_promos
    from {{ ref('src_bookings') }} b
    left join {{ ref('dim_promotion') }} p
      on b.promo_id = p.promo_id
     and p.promo_id != 'NO_PROMO'
     and b.booked_at_utc >= p.valid_from_utc
     and b.booked_at_utc < p.valid_to_utc
    where b.promo_id is not null
    group by b.booking_id
    having count(p.promo_sk) != 1
)
select key_id, violation_type from bad_promos
union all
select key_id, violation_type from null_promo_with_discount
union all
select key_id, 'PROMO_MISSING_OR_EXPIRED' as violation_type from real_promo_matches
