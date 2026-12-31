{{
    config(
        materialized='incremental' if var('mart_strategy', 'p0_full') == 'p1_partition_replace' else 'table',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ impacted_day_partition_cleanup('flight_days', 'flight_date_local') }}"
    )
}}

select
    flight_date_local,
    origin,
    destination,
    airline_code,
    cast(count(*) as bigint) as flight_count,
    {{ bool_count('cancelled') }} as cancelled_count,
    {{ bool_count('diverted') }} as diverted_count,
    {{ bool_count('eligible_arrival') }} as eligible_count,
    {{ bool_count('delayed_arrival') }} as delayed_count
from {{ ref('fact_flight_operations') }}
{{ impacted_day_partition_filter('flight_days', 'flight_date_local', 'where') }}
group by
    flight_date_local,
    origin,
    destination,
    airline_code
order by
    flight_date_local asc,
    origin asc,
    destination asc,
    airline_code asc
