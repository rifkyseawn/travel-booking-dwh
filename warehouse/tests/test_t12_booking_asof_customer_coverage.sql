-- T12: Verify every booking in src_bookings matches EXACTLY ONE active dim_customer version as-of booked_at_utc.
-- Evaluated from the left booking spine so unmatched bookings never silently disappear.
with match_counts as (
    select
        b.booking_id,
        b.customer_id,
        b.booked_at_utc,
        count(c.customer_sk) as matched_versions
    from {{ ref('src_bookings') }} b
    left join {{ ref('dim_customer') }} c
      on b.customer_id = c.customer_id
     and b.booked_at_utc >= c.valid_from_utc
     and (c.valid_to_utc is null or b.booked_at_utc < c.valid_to_utc)
    group by b.booking_id, b.customer_id, b.booked_at_utc
)
select
    booking_id,
    customer_id,
    booked_at_utc,
    matched_versions
from match_counts
where matched_versions != 1
