# Looker Studio Parity Specification · Offline Cloud Preparation

> **Execution scope:** Offline parity specification only. Live Looker Studio connection status is **NOT_RUN**.
> **Billing & Connector Caveat ([README.md](../README.md)):** The official Looker Studio BigQuery connector requires an **associated Google Cloud billing account**. BigQuery Sandbox availability alone **cannot guarantee** a connected Looker Studio dashboard. When no authorized billed connector is available, the portable offline [`dashboard/index.html`](../dashboard/index.html) and offline Parquet parity tests (`tests/integration/test_looker_parity.py`) remain the authoritative, zero-cost verification path.

This specification prevents BI metric drift if the serving layer is mirrored in Looker Studio on top of the offline BigQuery serving package ([`cloud/README.md`](README.md)). Every visual maps to **one independent serving table** with **one explicit date role** and **ratio-of-sums calculated fields** — never averaging daily percentages and never blending different calendar roles.

## 1. Visual-to-Table Mapping & Exact Calculated Fields

Every table and field below is validated offline against the Parquet schemas emitted by `travel-dwh export --dataset golden --target bigquery` (structured reference: [`cloud/examples/looker_parity_golden_b.json`](examples/looker_parity_golden_b.json)).

| Visual / Metric ID | BigQuery Source Table | Date Control Role | Allowed Filter Dimensions | Looker Studio Calculated Field (Ratio of Sums / Integer Cents) | Golden B Expected Value |
|---|---|---|---|---|---|
| **K01** Paid booking value | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | `SUM(paid_cents) / 100` | **`$500.00`** (`50000` cents) |
| Cohort refunds (USD) | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | `SUM(refund_cents) / 100` | **`$180.00`** (`18000` cents) |
| **K02** Net collected by cohort | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | `SUM(net_cents) / 100` | **`$320.00`** (`32000` cents; Jan 1 = `$270.00`) |
| **K05** Booking conversion | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | `CASE WHEN SUM(booking_count) = 0 THEN NULL ELSE SUM(paid_count) / SUM(booking_count) END` | **`80.00%`** (`4 / 5`) |
| **K06** Cohort refund incidence | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | `CASE WHEN SUM(paid_count) = 0 THEN NULL ELSE SUM(refunded_paid_count) / SUM(paid_count) END` | **`50.00%`** (`2 / 4`) |
| **K07** Refund amount ratio | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | `CASE WHEN SUM(paid_cents) = 0 THEN NULL ELSE SUM(refund_cents) / SUM(paid_cents) END` | **`36.00%`** (`18000 / 50000`) |
| **K12** Top directional routes | `mart_booking_cohort_daily` | `booking_date_utc` | `booking_date_utc`, `origin`, `destination`, `airline_code` | Dim: `CONCAT(origin, ' -> ', destination)` · Metric: `SUM(paid_cents) / 100` (sort desc, tie `origin ASC, destination ASC`) | **`JFK -> ORD: $300.00`**, `ORD -> BOS: $150.00`, `LAX -> SEA: $50.00` |
| **K03** Daily net cash flow (signed) | `mart_cashflow_daily` | `transaction_date_utc` | `transaction_date_utc`, `method` | `SUM(net_flow_cents) / 100` (preserve negative sign; never clip at 0) | **`2025-01-10 CARD: -$30.00`**, `2025-01-11 WALLET: -$150.00`, total `+$320.00` |
| **K08** Mean refund resolution (hrs) | `mart_cashflow_daily` | `transaction_date_utc` | `transaction_date_utc`, `method` | `CASE WHEN SUM(successful_refund_count) = 0 THEN NULL ELSE SUM(resolution_seconds) / (3600 * SUM(successful_refund_count)) END` | **`3.00 hrs`** (`32400s / 3`) |
| **K04** Payment success rate | `mart_payment_daily` | `attempt_date_utc` | `attempt_date_utc`, `method` | `CASE WHEN SUM(attempt_count) = 0 THEN NULL ELSE SUM(success_count) / SUM(attempt_count) END` | **`66.67%`** (`4 / 6`; CARD `2/4`, WALLET `2/2`) |
| **K09** Flight cancellation rate | `mart_flight_daily` | `flight_date_local` | `flight_date_local`, `origin`, `destination`, `airline_code` | `CASE WHEN SUM(flight_count) = 0 THEN NULL ELSE SUM(cancelled_count) / SUM(flight_count) END` | **`33.33%`** (`1 / 3`) |
| **K10** Arrival delay rate | `mart_flight_daily` | `flight_date_local` | `flight_date_local`, `origin`, `destination`, `airline_code` | `CASE WHEN SUM(eligible_count) = 0 THEN NULL ELSE SUM(delayed_count) / SUM(eligible_count) END` | **`50.00%`** (`1 / 2`; cancelled legs → `NULL` / `—`) |

## 2. Explicit Suppression Rules (Anti-Drift Guards)

1. **Suppress `K11` (Repeat Customer Rate) on pre-aggregated daily marts:** `mart_booking_cohort_daily` aggregates by `(booking_date_utc, origin, destination, airline_code)` and intentionally excludes `customer_id`. Never sum daily distinct customer counts in Looker Studio. Repeat customer rate (`33.33%` `1/3` overall; `0.00%` `0/2` on `2025-01-01`) must be read exclusively from the verified local HTML dashboard (`dashboard/index.html`) or direct SQL over `marts.mart_refund_impact`.
2. **Suppress cross-date blending:** Never create a Looker Studio data blend joining `mart_booking_cohort_daily` (`booking_date_utc`) to `mart_cashflow_daily` (`transaction_date_utc`), `mart_payment_daily` (`attempt_date_utc`), or `mart_flight_daily` (`flight_date_local`). Place each serving table in its own scoped page/section with its own labeled date range control.
3. **Suppress unweighted daily rate averages:** Never apply `AVG()` to daily percentages or hourly ratios. Every rate (`K04`, `K05`, `K06`, `K07`, `K08`, `K09`, `K10`) must sum integer numerators and denominators independently and divide once, rendering zero denominators as `—` (`NULL`), never `0%`.
4. **Suppress flight-outcome-attributed `K06` cross-mart joins:** Do not join `mart_flight_daily` to `mart_booking_cohort_daily` in BI; flight-outcome refund attribution belongs strictly to `marts.mart_refund_impact` in the local warehouse.

## 3. Unavailable Connector Path (Zero-Billing Fallback)

If the reviewer or operator does not have a separately authorized Google Cloud project with an active billing account for the Looker Studio BigQuery connector:

- Leave live BigQuery and Looker Studio validation unrun.
- Do **not** activate billing, attach personal payment cards, or substitute third-party CSV uploads as "BigQuery connector evidence."
- Run the offline parity check against the verified Parquet export locally:
  ```powershell
  uv run --locked --offline travel-dwh verify --dataset golden
  uv run --locked --offline travel-dwh export --dataset golden --target bigquery
  uv run --locked --offline pytest -q -m cloud
  ```
- Review the full interactive visual story (including `K11` repeat customers, `P2` fan-out drill, and blocked Batch `C` incident) in [`dashboard/index.html`](../dashboard/index.html).

## 4. Manual Live Connector Verification Checklist (Authorization Required)

Execute **only** after explicit remote authorization naming `<PROJECT_ID>`, `<DATASET_ID>`, `<REGION>`, billing/connector approval, and `maximum_bytes_billed <= 104857600` (`100 MiB`):

- [ ] Local `travel-dwh verify --dataset golden` and `travel-dwh export --dataset golden --target bigquery` exited `0` immediately prior to load.
- [ ] BigQuery isolated tables loaded via `bq load --replace --source_format=PARQUET` (zero DML) and reconciled via [`cloud/queries/reconciliation_checks.sql`](queries/reconciliation_checks.sql).
- [ ] Looker Studio report created with **4 separate BigQuery data sources** (no cross-date blends) and `K11` explicitly suppressed with a footnote referencing the local warehouse.
- [ ] **Golden B Checkpoint 1 (`K01` Paid Booking Value):** Scorecard on `mart_booking_cohort_daily` reads exactly **`$500.00`**.
- [ ] **Golden B Checkpoint 2 (`K02` Net Collected by Cohort):** Scorecard on `mart_booking_cohort_daily` reads exactly **`$320.00`** (and filtering `booking_date_utc = 2025-01-01` reads **`$270.00`**).
- [ ] **Golden B Checkpoint 3 (`K03` Signed Negative Cash Flow):** Daily cashflow bar on `mart_cashflow_daily` for `transaction_date_utc = 2025-01-10`, `method = CARD` reads exactly **`-$30.00`** (and `2025-01-11 WALLET` reads **`-$150.00`**, with zero bar on `2025-01-13`).
- [ ] Record returned BigQuery dry-run job statistics, manual Looker Studio readings, and dataset cleanup/60-day expiration status separately in `docs/review-example.md`.
