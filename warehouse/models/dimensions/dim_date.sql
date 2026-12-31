with observed_dates as (
    select flight_date_local as date_day from {{ ref('src_flights') }}
    union all
    select {{ utc_date('booked_at_utc') }} as date_day from {{ ref('src_bookings') }}
    union all
    select {{ utc_date('attempted_at_utc') }} as date_day from {{ ref('src_payments') }}
    union all
    select {{ utc_date('requested_at_utc') }} as date_day from {{ ref('src_refunds') }}
    union all
    select {{ utc_date('resolved_at_utc') }} as date_day from {{ ref('src_refunds') }}
    union all
    select {{ utc_date('occurred_at_utc') }} as date_day from {{ ref('src_booking_events') }}
    union all
    select {{ utc_date('effective_from_utc') }} as date_day from {{ ref('src_customer_versions') }}
    union all
    select cast('{{ var("calendar_start") }}' as date) as date_day
    union all
    select cast('{{ var("calendar_end") }}' as date) as date_day
    union all
    select {{ utc_date("cast('" ~ var('cutoff_utc') ~ "' as timestamptz) - interval 1 day") }} as date_day
),
bounds as (
    select
        min(date_day) as min_date,
        max(date_day) as max_date
    from observed_dates
    where date_day is not null
),
spine as (
    select cast(gs.generated_day as date) as date_day
    from bounds b
    cross join generate_series(b.min_date, b.max_date, interval 1 day) as gs(generated_day)
)
select
    date_day,
    cast(extract(year from date_day) as integer) as calendar_year,
    cast(extract(month from date_day) as integer) as month_number,
    cast(extract(day from date_day) as integer) as day_of_month,
    cast(extract(isodow from date_day) as integer) as iso_weekday,
    cast(date_trunc('month', date_day) as date) as month_start
from spine
order by date_day asc
