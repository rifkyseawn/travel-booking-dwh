-- Q1 Candidate: Direct read from pre-aggregated mart_booking_cohort_daily over the identical
-- booking_date_utc window, columns, and deterministic sort order as q1_baseline.sql.
select
    booking_date_utc,
    origin,
    destination,
    airline_code,
    booking_count,
    paid_count,
    paid_cents,
    refund_cents,
    net_cents,
    refunded_paid_count
from marts.mart_booking_cohort_daily
where booking_date_utc >= date '{start_date}'
  and booking_date_utc <= date '{end_date}'
order by
    booking_date_utc asc,
    origin asc,
    destination asc,
    airline_code asc
