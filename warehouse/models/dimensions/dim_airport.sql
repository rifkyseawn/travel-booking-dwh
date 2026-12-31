with airports as (
    select origin as airport_code from {{ ref('src_flights') }}
    union
    select destination as airport_code from {{ ref('src_flights') }}
)
select
    {{ dimension_sk('dim_airport', ['airport_code']) }} as airport_sk,
    airport_code
from airports
order by airport_code asc
