-- T02: Enforce composite primary key uniqueness on all four daily serving marts.
select 'mart_booking_cohort_daily' as mart_name, cast(booking_date_utc as varchar) || '|' || origin || '|' || destination || '|' || airline_code as pk
from {{ ref('mart_booking_cohort_daily') }}
group by booking_date_utc, origin, destination, airline_code
having count(*) > 1

union all

select 'mart_cashflow_daily' as mart_name, cast(transaction_date_utc as varchar) || '|' || method as pk
from {{ ref('mart_cashflow_daily') }}
group by transaction_date_utc, method
having count(*) > 1

union all

select 'mart_payment_daily' as mart_name, cast(attempt_date_utc as varchar) || '|' || method as pk
from {{ ref('mart_payment_daily') }}
group by attempt_date_utc, method
having count(*) > 1

union all

select 'mart_flight_daily' as mart_name, cast(flight_date_local as varchar) || '|' || origin || '|' || destination || '|' || airline_code as pk
from {{ ref('mart_flight_daily') }}
group by flight_date_local, origin, destination, airline_code
having count(*) > 1
