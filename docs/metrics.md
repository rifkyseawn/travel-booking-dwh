# Business Metric Contracts (`K01`–`K12`)

> This page defines metric formulas, date roles, rounding, zero-denominator behavior, and the integer-cent golden controls.

## Metric Summary and Golden Batch B Controls

All monetary amounts are stored and reconciled in **exact integer USD cents (`BIGINT`)** and divided by 100 only at display time with half-up rounding.

| ID | Metric | Date Role | Serving Mart | Golden A | Golden B (Active) | Isolated C2 |
|---|---|---|---|---:|---:|---:|
| **K01** | Paid booking value | `booking_date_utc` | `mart_booking_cohort_daily` | `$500.00` | `$500.00` | `$500.00` |
| **K02** | Net collected by cohort | `booking_date_utc` | `mart_booking_cohort_daily` | `$330.00` | **`$320.00`** | `$250.00` |
| **K03** | Daily net cash flow (10 Jan CARD) | `transaction_date_utc` | `mart_cashflow_daily` | `-$20.00` | **`-$30.00`** | `-$30.00` |
| **K04** | Payment success rate | `attempt_date_utc` | `mart_payment_daily` | `66.67%` (`4/6`) | `66.67%` (`4/6`) | `66.67%` (`4/6`) |
| **K05** | Booking conversion | `booking_date_utc` | `mart_booking_cohort_daily` | `80.00%` (`4/5`) | `80.00%` (`4/5`) | `80.00%` (`4/5`) |
| **K06** | Refund incidence | `booking_date_utc` / `flight_date_local` | `mart_booking_cohort_daily` / `mart_refund_impact` | `50.00%` (`2/4`) | `50.00%` (`2/4`) | `50.00%` (`2/4`) |
| **K07** | Refund amount ratio | `booking_date_utc` | `mart_booking_cohort_daily` | `34.00%` | `36.00%` | `50.00%` |
| **K08** | Average refund resolution | `resolution_date_utc` | `mart_cashflow_daily` | `3.00 hrs` (`21,600s/2`) | `3.00 hrs` (`32,400s/3`) | `2.50 hrs` (`36,000s/4`) |
| **K09** | Flight cancellation rate | `flight_date_local` | `mart_flight_daily` | `33.33%` (`1/3`) | `33.33%` (`1/3`) | `33.33%` (`1/3`) |
| **K10** | Arrival delay rate | `flight_date_local` | `mart_flight_daily` | `50.00%` (`1/2`) | `50.00%` (`1/2`) | `50.00%` (`1/2`) |
| **K11** | Repeat customer rate | `booking_date_utc` (recomputed per filter) | `mart_refund_impact` | `33.33%` (`1/3`) | `33.33%` (`1/3`) | `33.33%` (`1/3`) |
| **K12** | Top directed routes | `booking_date_utc` | `mart_booking_cohort_daily` | `JFK→ORD $300`, `ORD→BOS $150`, `LAX→SEA $50` | Same | Same |

## Guardrails Enforced in Code & SQL

- **Strict date-role separation:** Daily cohort net (`booking_date_utc`) is never joined to or equated with daily cash flow (`transaction_date_utc`). No cash movement appears on receipt date `2025-01-13`.
- **Zero-denominator safety (T19):** Missing denominators (e.g., delay rate on cancelled leg `F2`) return SQL `NULL` and render as em dash `—` alongside explicit sample counts — never `0%`, `NaN`, or `Infinity`.
- **Independent verification:** Every candidate release is reconciled cell-by-cell against raw CSVs by [`src/travel_dwh/checks/raw.py`](../src/travel_dwh/checks/raw.py) and [`src/travel_dwh/checks/reconcile.py`](../src/travel_dwh/checks/reconcile.py) at zero-cent tolerance.
