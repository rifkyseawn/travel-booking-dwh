-- BigQuery Standard SQL DDL for Travel Booking & Flight Operations DWH (Offline P2 Serving Package)
-- Sandbox-compatible: isolated table definitions only (NO DML / NO MERGE / NO billing assumption).
-- Replace `${PROJECT_ID}` and `${DATASET_ID}` with an explicitly authorized isolated demo target.

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${DATASET_ID}.mart_booking_cohort_daily` (
    booking_date_utc DATE NOT NULL,
    origin STRING NOT NULL,
    destination STRING NOT NULL,
    airline_code STRING NOT NULL,
    booking_count INT64 NOT NULL,
    paid_count INT64 NOT NULL,
    paid_cents INT64 NOT NULL,
    refund_cents INT64 NOT NULL,
    net_cents INT64 NOT NULL,
    refunded_paid_count INT64 NOT NULL
)
PARTITION BY booking_date_utc
OPTIONS (
    description = 'Daily booking cohort economics in integer USD cents (UTC booking day).'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${DATASET_ID}.mart_cashflow_daily` (
    transaction_date_utc DATE NOT NULL,
    method STRING NOT NULL,
    capture_cents INT64 NOT NULL,
    refund_cents INT64 NOT NULL,
    net_flow_cents INT64 NOT NULL,
    successful_refund_count INT64 NOT NULL,
    resolution_seconds INT64 NOT NULL
)
PARTITION BY transaction_date_utc
OPTIONS (
    description = 'Daily signed cash movement by payment method (UTC attempt/resolution day; negative days preserved).'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${DATASET_ID}.mart_payment_daily` (
    attempt_date_utc DATE NOT NULL,
    method STRING NOT NULL,
    attempt_count INT64 NOT NULL,
    success_count INT64 NOT NULL,
    failed_count INT64 NOT NULL,
    captured_cents INT64 NOT NULL
)
PARTITION BY attempt_date_utc
OPTIONS (
    description = 'Daily payment attempt funnel and captured USD cents by payment method (UTC attempt day).'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${DATASET_ID}.mart_flight_daily` (
    flight_date_local DATE NOT NULL,
    origin STRING NOT NULL,
    destination STRING NOT NULL,
    airline_code STRING NOT NULL,
    flight_count INT64 NOT NULL,
    cancelled_count INT64 NOT NULL,
    diverted_count INT64 NOT NULL,
    eligible_count INT64 NOT NULL,
    delayed_count INT64 NOT NULL
)
PARTITION BY flight_date_local
OPTIONS (
    description = 'Daily flight operations outcomes by route and reporting carrier (local flight date).'
);

-- Partition-pruning comparison pair (synthetic payment keys only; zero personal data):
-- 1) Unpartitioned baseline copy
CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${DATASET_ID}.fact_payments_unpartitioned` (
    payment_id STRING NOT NULL,
    booking_id STRING NOT NULL,
    method STRING NOT NULL,
    attempt_date_utc DATE NOT NULL,
    attempted_at_utc TIMESTAMP NOT NULL,
    status STRING NOT NULL,
    requested_cents INT64 NOT NULL,
    captured_cents INT64 NOT NULL
)
OPTIONS (
    description = 'Unpartitioned synthetic payment attempt fact for BigQuery dry-run scan comparison.'
);

-- 2) Day-partitioned candidate copy (partitioned by attempt_date_utc)
CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${DATASET_ID}.fact_payments_partitioned` (
    payment_id STRING NOT NULL,
    booking_id STRING NOT NULL,
    method STRING NOT NULL,
    attempt_date_utc DATE NOT NULL,
    attempted_at_utc TIMESTAMP NOT NULL,
    status STRING NOT NULL,
    requested_cents INT64 NOT NULL,
    captured_cents INT64 NOT NULL
)
PARTITION BY attempt_date_utc
CLUSTER BY method, status
OPTIONS (
    require_partition_filter = true,
    description = 'Date-partitioned synthetic payment attempt fact for BigQuery dry-run scan comparison.'
);
