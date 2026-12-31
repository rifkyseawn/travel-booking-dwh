# Business Requirements Index

> This page summarizes the stakeholder requirements, operating objectives, simulation assumptions, and literal acceptance controls used by the local implementation.

This bridge links each stakeholder requirement to its implemented warehouse models, controls, and verification evidence without duplicating the authoritative specification.

| ID | Stakeholder | Implemented Artifacts | Verification Evidence |
|---|---|---|---|
| **BR01** | BI Analyst | [`mart_booking_cohort_daily.sql`](../warehouse/models/marts/mart_booking_cohort_daily.sql), [`mart_refund_impact.sql`](../warehouse/models/marts/mart_refund_impact.sql) | [`tests/integration/test_financial_marts.py`](../tests/integration/test_financial_marts.py), Overview tab (`K01`, `K02`, `K05`, `K11`, `K12`) |
| **BR02** | Finance | [`int_booking_economics.sql`](../warehouse/models/intermediate/int_booking_economics.sql), [`mart_cashflow_daily.sql`](../warehouse/models/marts/mart_cashflow_daily.sql), [`fanout_demo.sql`](../warehouse/analyses/fanout_demo.sql) | [`tests/regression/test_reconciliation_and_fanout.py`](../tests/regression/test_reconciliation_and_fanout.py), A→B toggle & Payments tab |
| **BR03** | Payment Owner | [`fact_payments.sql`](../warehouse/models/facts/fact_payments.sql), [`mart_payment_daily.sql`](../warehouse/models/marts/mart_payment_daily.sql) | [`tests/integration/test_facts.py`](../tests/integration/test_facts.py), `K04` by attempt day & method |
| **BR04** | Operations | [`fact_flight_operations.sql`](../warehouse/models/facts/fact_flight_operations.sql), [`mart_flight_daily.sql`](../warehouse/models/marts/mart_flight_daily.sql) | [`tests/integration/test_operations_marts.py`](../tests/integration/test_operations_marts.py), Flight Operations tab (`K09`, `K10`, `K06` caveat) |
| **BR05** | Warehouse Engineer | [`src/travel_dwh/publish/`](../src/travel_dwh/publish/), [`src/travel_dwh/batch/`](../src/travel_dwh/batch/), [`src/travel_dwh/report/review.py`](../src/travel_dwh/report/review.py) | [docs/test-matrix.md](test-matrix.md) (`T01`–`T28`), [docs/review-example.md](review-example.md), Pipeline Health tab |
| **BR06** | Reviewer | [README.md](../README.md), [`dashboard/index.html`](../dashboard/index.html), [docs/demo.md](demo.md) | 4-command offline reproduction & Chrome 158 390px/1440px captures |
| **BR07** | Maintainer | [`src/travel_dwh/sources/`](../src/travel_dwh/sources/), [docs/sources.md](sources.md) | Strict separation of Golden / `sim-v2` / BTS / cloud evidence |
