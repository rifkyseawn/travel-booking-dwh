select
    booking_id,
    cast(coalesce(sum(case when status = 'SUCCEEDED' then captured_cents else 0 end), 0) as bigint) as paid_cents,
    cast(count(*) as bigint) as attempt_count,
    cast(sum(case when status = 'SUCCEEDED' then 1 else 0 end) as bigint) as success_count
from {{ ref('fact_payments') }}
group by booking_id
