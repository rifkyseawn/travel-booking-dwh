-- T05: Verify dim_date is strictly continuous with zero missing days between min and max.
with stats as (
    select
        min(date_day) as min_date,
        max(date_day) as max_date,
        count(*) as observed_days
    from {{ ref('dim_date') }}
)
select
    min_date,
    max_date,
    observed_days,
    datediff('day', min_date, max_date) + 1 as expected_days
from stats
where observed_days != datediff('day', min_date, max_date) + 1
   or observed_days = 0
