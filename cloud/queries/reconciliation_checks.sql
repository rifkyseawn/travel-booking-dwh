-- BigQuery SELECT-Only Reconciliation Checks against Local export_manifest.json (NO DML)
-- Compare returned integer-cent sums and per-day counts against local DuckDB totals before connecting BI visuals.

-- 1) Global cohort vs cashflow net parity (golden B expected: paid=50000, refund=18000, net=32000)
SELECT
    'cohort_totals' AS check_name,
    SUM(booking_count) AS bookings,
    SUM(paid_count) AS paid_bookings,
    SUM(paid_cents) AS paid_cents,
    SUM(refund_cents) AS refund_cents,
    SUM(net_cents) AS net_cents
FROM `${PROJECT_ID}.${DATASET_ID}.mart_booking_cohort_daily`
UNION ALL
SELECT
    'cashflow_totals' AS check_name,
    CAST(NULL AS INT64) AS bookings,
    CAST(NULL AS INT64) AS paid_bookings,
    SUM(capture_cents) AS paid_cents,
    SUM(refund_cents) AS refund_cents,
    SUM(net_flow_cents) AS net_cents
FROM `${PROJECT_ID}.${DATASET_ID}.mart_cashflow_daily`;

-- 2) Signed negative cashflow day check (golden B expected: 2025-01-10 CARD = -3000, 2025-01-11 WALLET = -15000)
SELECT
    transaction_date_utc,
    method,
    capture_cents,
    refund_cents,
    net_flow_cents
FROM `${PROJECT_ID}.${DATASET_ID}.mart_cashflow_daily`
WHERE net_flow_cents < 0
ORDER BY transaction_date_utc ASC, method ASC;

-- 3) Flight operations totals (golden B expected: 3 flights, 1 cancelled, 2 eligible, 1 delayed)
SELECT
    SUM(flight_count) AS flights_total,
    SUM(cancelled_count) AS cancelled_total,
    SUM(diverted_count) AS diverted_total,
    SUM(eligible_count) AS eligible_total,
    SUM(delayed_count) AS delayed_total
FROM `${PROJECT_ID}.${DATASET_ID}.mart_flight_daily`;
