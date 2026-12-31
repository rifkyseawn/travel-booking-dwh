with carriers as (
    select distinct airline_code
    from {{ ref('src_flights') }}
)
select
    {{ dimension_sk('dim_airline', ['airline_code']) }} as airline_sk,
    airline_code
from carriers
order by airline_code asc
