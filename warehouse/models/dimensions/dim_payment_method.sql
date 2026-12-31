with methods as (
    select distinct method
    from {{ ref('src_payments') }}
)
select
    {{ dimension_sk('dim_payment_method', ['method']) }} as method_sk,
    method
from methods
order by method asc
