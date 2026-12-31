-- BigQuery Equivalent Dry-Run Partition Comparison Queries (SELECT-only; NO DML)
-- Run ONLY after explicit remote authorization with maximum_bytes_billed <= 104857600 (100 MiB).
-- Both queries use identical literal bounded date predicates so byte estimates are strictly comparable.

-- ============================================================================
-- ARM A: Unpartitioned Baseline
-- ============================================================================
SELECT
    attempt_date_utc,
    method,
    COUNT(*) AS attempt_count,
    SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END) AS success_count,
    SUM(CASE WHEN status = 'SUCCEEDED' THEN captured_cents ELSE 0 END) AS captured_cents
FROM `${PROJECT_ID}.${DATASET_ID}.fact_payments_unpartitioned`
WHERE attempt_date_utc BETWEEN DATE '2025-01-01' AND DATE '2025-01-03'
GROUP BY attempt_date_utc, method
ORDER BY attempt_date_utc ASC, method ASC;

-- ============================================================================
-- ARM B: Date-Partitioned Candidate (PARTITION BY attempt_date_utc)
-- ============================================================================
SELECT
    attempt_date_utc,
    method,
    COUNT(*) AS attempt_count,
    SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END) AS success_count,
    SUM(CASE WHEN status = 'SUCCEEDED' THEN captured_cents ELSE 0 END) AS captured_cents
FROM `${PROJECT_ID}.${DATASET_ID}.fact_payments_partitioned`
WHERE attempt_date_utc BETWEEN DATE '2025-01-01' AND DATE '2025-01-03'
GROUP BY attempt_date_utc, method
ORDER BY attempt_date_utc ASC, method ASC;
