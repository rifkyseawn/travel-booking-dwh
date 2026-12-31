# Equivalent Workload Benchmarks (`Q1`, `Q2`, `Q3`)

> **Status: `COMPLETE` (`bench_medium_s42_verified`, verified on `medium` preset = 100,000 bookings, seed 42).**  
> The benchmark protocol uses identical inputs, alternating trials, plan capture, and output parity checks.

All three equivalent workload pairs were executed under identical inputs, thread limits (`duckdb_threads=2`, `dbt_threads=1`, `memory_limit=2GB`), monotonic wall-clock timing through consumed output, **1 discarded warm-up + 3 alternating `AB/BA/AB` measured trials per arm** (24 trials total), exact canonical output-digest parity verification outside the timer, and separate `EXPLAIN ANALYZE` plan capture.

## Measured Environment & Population (`bench_medium_s42_verified`)

- **Host:** Linux x86_64 (`Python 3.11.18`, `DuckDB 1.4.5`, `dbt-core 1.10.23`, `dbt-duckdb 1.10.1`)
- **Dataset population (`medium`, seed `42`):** `100,000` bookings, `5,000` flights, `107,763` signed cashflow movements (`754,422` total rows across all 19 business warehouse relations; `73.2 MB` DuckDB file)
- **Batch B incremental delta:** `8,383` changed/impacted keys spanning `90` cohort days and `92` cashflow days (`mart_strategy=p1_partition_replace`)
- **Cache caveat:** OS page cache is treated as **uncontrolled warm** across alternating `AB/BA/AB` trials; system caches are never flushed.
- **Scale scope boundary:** `medium` (`100,000` bookings) is measured below. The `scale` preset (`1,000,000` bookings) remains a preflight-gated manual experiment and is **not** claimed here.

## Results Summary (All 3 Pairs `parity_ok = true`, `complete = true`)

| Pair | Window | Baseline Arm | Candidate Arm | Baseline Median (Min–Max) | Candidate Median (Min–Max) | Ratio (`Base / Cand`) | Rows & Parity |
|---|---|---|---|---:|---:|---:|---|
| **Q1 · Serving** | `2024-11-02`..`2025-01-30` | Grain-safe join over atomic facts with pre-aggregated payment & refund CTEs (`q1_baseline.sql`) | Direct select from `marts.mart_booking_cohort_daily` (`q1_mart.sql`) | `81.11 ms` (`80.10`–`82.97 ms`) | `4.88 ms` (`4.83`–`4.88 ms`) | **`16.63x`** | `360` rows · **PASS** (`c41ce867…`) |
| **Q2 · Refresh** | `2025-01-01`..`2025-01-31` | Fresh full rebuild (`--full-refresh`, `p0_full`) through Batch B from pre-landed raw | Copy closed `72.4 MB` parent A + impact plan + incremental Batch B (`p1_partition_replace`) | Total: `46,912.32 ms` (`46,802.57`–`47,958.72 ms`)<br>dbt-only: `34,842.40 ms` | Total: `44,294.10 ms` (`42,111.58`–`46,523.77 ms`)<br>dbt-only: `28,658.05 ms` | Total: **`1.06x`**<br>dbt-only: **`1.22x`** | `754,422` rows · **PASS** (`95a7e1a2…`) |
| **Q3 · Files** | `2024-11-02`..`2024-11-08` (7-day movement range) | 4 unpartitioned ZSTD Parquet files (`225,787` bytes, all days interleaved; `q3_unpartitioned.sql`) | 92 Hive day-partitioned ZSTD Parquet files (`7/92` selected = `9,925` bytes; `q3_partitioned.sql`) | `9.34 ms` (`7.84`–`9.99 ms`) | `12.98 ms` (`12.38`–`14.18 ms`) | **`0.72x`** *(slower at 225 KB)* | `14` rows · **PASS** (`27d9f31d…`) |

## Plan Evidence & Engineering Conclusions

1. **Q1 (`16.63x` faster serving):** `EXPLAIN ANALYZE` shows `q1_baseline.sql` (`0.0866s`) scanning `fact_bookings`, `fact_flight_operations`, `fact_payments`, and `fact_refunds` with two pre-aggregation `HASH_GROUP_BY` operators and three hash joins before the final daily cohort grouping, whereas `q1_mart.sql` (`0.0042s`) performs a direct 360-row scan + sort over `marts.mart_booking_cohort_daily`. Mart construction cost is paid once during batch build (`Q2`) and amortized across repeated dashboard/BI reads.
2. **Q2 (`1.06x` total, `1.22x` dbt-only):** In `medium` Batch B, late refunds and customer tier updates impact `8,383` keys dispersed across **all 90 cohort days and 92 cashflow days**. Consequently, dbt execution alone improves by `1.22x` (`28.66s` vs `34.84s`), while total wall time is nearly equal (`44.29s` vs `46.91s`) because copying the closed `72.4 MB` parent DuckDB file and materializing the transitive impact plan add ~`15.6s` of fixed overhead. This empirically confirms the tuning rule in [docs/benchmark.md](benchmark.md): at ~100k bookings on high-dispersion restatement days, full refresh and incremental refresh are comparable in local wall time, while the incremental impact graph remains essential for correctness and larger multi-million-row daily workloads.
3. **Q3 (`0.72x` wall time despite `95.6%` byte reduction):** `EXPLAIN ANALYZE` confirms Hive directory pruning worked as intended (`File Filters: transaction_date_utc BETWEEN '2024-11-02' AND '2024-11-08'`, `Scanning Files: 7/92`, `9,925` selected bytes vs `225,787` unpartitioned bytes = **`95.6%` fewer bytes**). However, because the entire 107,763-row movement dataset compresses to just `225 KB`, globbing 92 directories and opening 7 tiny `~1.4 KB` daily Parquet files incurs more filesystem metadata overhead than DuckDB scanning 4 sorted `~56 KB` unpartitioned files with min/max row-group pruning (`Total Files Read: 4`, `664` rows passed filter).

## Justified Next Experiment

Coalesce tiny daily Parquet partitions into **monthly Hive partitions** (e.g., `transaction_month_utc=YYYY-MM`, reducing 92 tiny files to 3–4 files) for local DuckDB workloads under 100 MB, and reserve daily partitioning for multi-gigabyte object-store / BigQuery tables (see [cloud/README.md](../cloud/README.md) for the offline BigQuery dry-run partition template).

## Exact Reproduction Commands

```powershell
# Single-command run (no wall-timeout terminal)
uv run --locked --offline travel-dwh benchmark --preset medium --seed 42

# Equivalent resumable pair-by-pair run (for terminals with 10-minute command caps)
uv run --locked --offline travel-dwh benchmark --preset medium --seed 42 --pairs Q1,Q3 --run-id bench_medium_s42_verified --keep-workspace
uv run --locked --offline travel-dwh benchmark --preset medium --seed 42 --pairs Q2 --repetitions 3 --run-id bench_medium_s42_verified
```

Full raw trial logs (`trials.csv`), machine environment metadata (`environment.json`), `EXPLAIN ANALYZE` text plans (`plans/*.txt`), and machine-checked `parity.json` (`complete: true`) are persisted under `var/benchmarks/latest/` and automatically referenced by item 15 of [docs/review-example.md](review-example.md).
