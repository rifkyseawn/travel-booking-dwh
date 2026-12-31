-- T14: Validate flight flags (cannot both cancel and divert) and arr_delay_min / arr_del15 indicator consistency.
select
    flight_id,
    cancelled,
    diverted,
    arr_delay_min,
    arr_del15,
    outcome,
    eligible_arrival,
    delayed_arrival
from {{ ref('fact_flight_operations') }}
where (cancelled and diverted)
   or (arr_delay_min is null and arr_del15 is not null)
   or (arr_delay_min is not null and arr_del15 is not null and arr_del15 != (arr_delay_min >= 15))
   or (eligible_arrival and (arr_del15 is null or arr_del15 != (arr_delay_min >= 15)))
   or (not eligible_arrival and delayed_arrival)
