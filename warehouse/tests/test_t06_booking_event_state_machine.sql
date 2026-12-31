-- T06: Validate booking event state machine, contiguous sequence_no, monotonic times, and PAID/payment alignment.
with dup_seq as (
    select
        booking_id,
        'DUPLICATE_SEQUENCE_NO' as violation_type,
        cast(sequence_no as varchar) as detail
    from {{ ref('fact_booking_status_events') }}
    group by booking_id, sequence_no
    having count(*) > 1
),
booking_event_stats as (
    select
        b.booking_id,
        b.booked_at_utc,
        count(e.event_id) as ev_count,
        min(e.sequence_no) as min_seq,
        max(e.sequence_no) as max_seq,
        count(distinct e.sequence_no) as distinct_seq,
        max(case when e.sequence_no = 1 then e.event_type end) as seq1_type,
        max(case when e.sequence_no = 1 then e.occurred_at_utc end) as seq1_ts,
        max(case when e.sequence_no = 2 then e.event_type end) as seq2_type,
        max(case when e.sequence_no = 2 then e.occurred_at_utc end) as seq2_ts,
        max(case when e.sequence_no = 3 then e.event_type end) as seq3_type,
        max(case when e.sequence_no = 3 then e.occurred_at_utc end) as seq3_ts,
        sum(case when e.event_type = 'PAID' then 1 else 0 end) as paid_ev_count,
        sum(case when e.event_type = 'EXPIRED' then 1 else 0 end) as expired_ev_count,
        sum(case when e.event_type = 'CANCELLED' then 1 else 0 end) as cancelled_ev_count
    from {{ ref('fact_bookings') }} b
    left join {{ ref('fact_booking_status_events') }} e
      on b.booking_id = e.booking_id
    group by b.booking_id, b.booked_at_utc
),
payment_stats as (
    select
        booking_id,
        sum(case when status = 'SUCCEEDED' then 1 else 0 end) as succeeded_pay_count,
        max(case when status = 'SUCCEEDED' then attempted_at_utc end) as succeeded_pay_ts,
        max(attempted_at_utc) as latest_attempt_ts
    from {{ ref('fact_payments') }}
    group by booking_id
),
state_violations as (
    select
        s.booking_id,
        'INVALID_EVENT_SEQUENCE_OR_STATE' as violation_type,
        coalesce(s.seq1_type, 'NULL') || '->' || coalesce(s.seq2_type, 'NULL') || '->' || coalesce(s.seq3_type, 'NULL') as detail
    from booking_event_stats s
    left join payment_stats p
      on s.booking_id = p.booking_id
    where s.ev_count < 2
       or s.ev_count > 3
       or s.min_seq != 1
       or s.max_seq != s.ev_count
       or s.distinct_seq != s.ev_count
       or s.seq1_type != 'CREATED'
       or s.seq1_ts != s.booked_at_utc
       or s.seq2_type not in ('PAID', 'EXPIRED')
       or s.seq2_ts < s.seq1_ts
       or (s.ev_count = 3 and (s.seq2_type != 'PAID' or s.seq3_type != 'CANCELLED' or s.seq3_ts < s.seq2_ts))
       or (s.paid_ev_count = 1 and coalesce(p.succeeded_pay_count, 0) != 1)
       or (s.paid_ev_count = 0 and coalesce(p.succeeded_pay_count, 0) != 0)
       or (s.paid_ev_count = 1 and s.seq2_ts != p.succeeded_pay_ts)
       or (s.expired_ev_count = 1 and p.latest_attempt_ts is not null and p.latest_attempt_ts > s.seq2_ts)
       or (s.paid_ev_count = 1 and p.latest_attempt_ts is not null and p.latest_attempt_ts > p.succeeded_pay_ts)
)
select * from dup_seq
union all
select * from state_violations
