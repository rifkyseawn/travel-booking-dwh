-- T15: Admitted src_flights leg IDs must equal fact_flight_operations leg IDs exactly (preserves unbooked legs, no fan-out).
with missing_in_fact as (
    select flight_id, 'MISSING_IN_FACT' as discrepancy
    from {{ ref('src_flights') }}
    except
    select flight_id, 'MISSING_IN_FACT' as discrepancy
    from {{ ref('fact_flight_operations') }}
),
extra_in_fact as (
    select flight_id, 'EXTRA_IN_FACT' as discrepancy
    from {{ ref('fact_flight_operations') }}
    except
    select flight_id, 'EXTRA_IN_FACT' as discrepancy
    from {{ ref('src_flights') }}
)
select * from missing_in_fact
union all
select * from extra_in_fact
