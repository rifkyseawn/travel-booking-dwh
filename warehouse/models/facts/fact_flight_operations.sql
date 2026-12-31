{{
    config(
        materialized='incremental',
        unique_key='flight_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with flights as (
    select
        flight_id,
        flight_date_local,
        airline_code,
        flight_no,
        origin,
        destination,
        scheduled_dep_hhmm,
        cancelled,
        diverted,
        arr_delay_min,
        arr_del15
    from {{ ref('src_flights') }} as f
    {{ impacted_key_filter('flights', 'f.flight_id') }}
)
select
    f.flight_id,
    f.flight_date_local,
    f.airline_code,
    f.flight_no,
    f.origin,
    f.destination,
    f.scheduled_dep_hhmm,
    f.cancelled,
    f.diverted,
    f.arr_delay_min,
    f.arr_del15,
    al.airline_sk,
    orig.airport_sk as origin_airport_sk,
    dest.airport_sk as destination_airport_sk,
    case
        when f.cancelled then 'CANCELLED'
        when f.diverted then 'DIVERTED'
        when f.arr_delay_min is null then 'UNKNOWN'
        when f.arr_delay_min >= 15 then 'DELAYED'
        else 'ON_TIME'
    end as outcome,
    (not f.cancelled and not f.diverted and f.arr_delay_min is not null) as eligible_arrival,
    (not f.cancelled and not f.diverted and f.arr_delay_min is not null and f.arr_delay_min >= 15) as delayed_arrival
from flights f
left join {{ ref('dim_airline') }} al
    on f.airline_code = al.airline_code
left join {{ ref('dim_airport') }} orig
    on f.origin = orig.airport_code
left join {{ ref('dim_airport') }} dest
    on f.destination = dest.airport_code
