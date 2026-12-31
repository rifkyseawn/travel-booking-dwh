-- Reviewer drill query: trace booking cohort rows down to individual bookings, attempts, refunds, and receipt clocks.
select
    b.booking_date_utc,
    b.booking_id,
    b.customer_id,
    c.tier as tier_at_booking,
    pr.promo_code,
    f.origin,
    f.destination,
    f.airline_code,
    e.paid_cents,
    e.refund_cents,
    e.net_cents,
    e.last_event_type,
    sb.received_at_utc as booking_received_at_utc
from {{ ref('fact_bookings') }} b
join {{ ref('int_booking_economics') }} e on b.booking_id = e.booking_id
join {{ ref('fact_flight_operations') }} f on b.flight_id = f.flight_id
join {{ ref('dim_customer') }} c on b.customer_sk = c.customer_sk
join {{ ref('dim_promotion') }} pr on b.promo_sk = pr.promo_sk
join {{ ref('src_bookings') }} sb on b.booking_id = sb.booking_id
order by b.booking_date_utc asc, b.booking_id asc
