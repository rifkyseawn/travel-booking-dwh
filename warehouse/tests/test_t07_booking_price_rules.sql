-- T07: Validate booking currency USD, 0 <= discount_cents < list_cents, payable_cents = list - discount > 0.
select
    booking_id,
    list_cents,
    discount_cents,
    payable_cents,
    currency
from {{ ref('fact_bookings') }}
where currency != 'USD'
   or discount_cents < 0
   or discount_cents >= list_cents
   or payable_cents != list_cents - discount_cents
   or payable_cents <= 0
