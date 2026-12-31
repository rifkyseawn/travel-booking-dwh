-- T15: Reconcile mart_flight_daily leg sums exactly against fact_flight_operations (preserving unbooked legs).
with fact_sums as (
    select
        cast(count(*) as bigint) as flight_count,
        {{ bool_count('cancelled') }} as cancelled_count,
        {{ bool_count('diverted') }} as diverted_count,
        {{ bool_count('eligible_arrival') }} as eligible_count,
        {{ bool_count('delayed_arrival') }} as delayed_count
    from {{ ref('fact_flight_operations') }}
),
mart_sums as (
    select
        coalesce(sum(flight_count), 0) as flight_count,
        coalesce(sum(cancelled_count), 0) as cancelled_count,
        coalesce(sum(diverted_count), 0) as diverted_count,
        coalesce(sum(eligible_count), 0) as eligible_count,
        coalesce(sum(delayed_count), 0) as delayed_count
    from {{ ref('mart_flight_daily') }}
)
select
    m.flight_count as observed_flights,
    f.flight_count as expected_flights
from mart_sums m
cross join fact_sums f
where m.flight_count != f.flight_count
   or m.cancelled_count != f.cancelled_count
   or m.diverted_count != f.diverted_count
   or m.eligible_count != f.eligible_count
   or m.delayed_count != f.delayed_count
