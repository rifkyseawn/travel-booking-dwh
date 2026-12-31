{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with events as (
    select
        event_id,
        booking_id,
        occurred_at_utc,
        event_type,
        sequence_no
    from {{ ref('src_booking_events') }} as e
    {{ impacted_key_filter('booking_events', 'e.event_id') }}
)
select
    e.event_id,
    e.booking_id,
    e.occurred_at_utc,
    e.event_type,
    e.sequence_no,
    {{ utc_date('e.occurred_at_utc') }} as event_date_utc
from events e
