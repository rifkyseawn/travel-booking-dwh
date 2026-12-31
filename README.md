# Travel Booking & Flight Operations Data Warehouse (`travel-dwh`)

![Golden Batch B Overview dashboard rendered offline at 1440px showing Paid Booking Value $500.00, Cohort Refunds $180.00, Net Collected $320.00, Repeat Customer Rate 33.33% (1/3), and persistent blocked Batch C OVER_REFUND incident banner](docs/screenshots/golden-overview-1440.png)

> **Independent portfolio simulation:** All bookings, payments, refunds, promotions, and customer accounts in this repository are **fictional synthetic transactions**. No real customer PII, proprietary company rules, live payment processing, or employer affiliation is represented. Built as an independent data warehouse engineering portfolio case by Rifky Setiawan.

## The Finance & Warehouse Problem Solved

Three recurring warehouse defects drive the design of this project:

1. **Silent cohort drift from late refunds (BR02 / T20):** Batch **B** delivers a late `$10.00` refund (`R3`, resolved 10 Jan, received 13 Jan) alongside an exact replay of payment `P2`. A naive event-time watermark misses `R3`; this pipeline tracks immutable accepted batch manifests, expands impacted keys across `refund → payment → booking`, and cleanly restates the **1 Jan cohort net from `$280.00` to `$270.00`** and **10 Jan CARD net cash flow to `-$30.00`** while keeping **13 Jan cash flow at `$0.00`**.
2. **Fan-out revenue inflation and broken distinct-sum hacks (BR01 / T16 / T18):** Joining payments directly to refunds repeats `P2` (`$100.00`) across `R1` and `R3`, inflating captured total to **`$600.00`** instead of **`$500.00`** (isolated in [`warehouse/analyses/fanout_demo.sql`](warehouse/analyses/fanout_demo.sql)). Using `SUM(DISTINCT amount)` fails when two legitimate bookings pay identical amounts (`$100 + $100 = $200` collapses to `$100`, proven in T18). Pre-aggregating payments and refunds separately at booking grain produces exact integer-cent balances reconciled by an independent standard-library raw reducer.
3. **Atomic release protection against bad upstream data (BR05 / T10 / T23):** Batch **C** delivers `R4 = $80.00`, which would push cumulative refunds on `P2` to **`$110.00` against its `$100.00` capture**. Gate `T10 OVER_REFUND` blocks promotion (`exit 3`), quarantines `R4` with exact cap/observed evidence, preserves active release **B (`$320.00` net)** untouched via atomic pointer swap, and surfaces the incident on the dashboard without contaminating approved KPIs.

## Verified Golden Findings (Batch B Active · Batch C Blocked)

| Control Metric | Batch A (`2025-01-13` UTC) | Batch B (`2025-01-14` UTC, Active) | Bad Join / Blocked Incident |
|---|---:|---:|---|
| **K01** Paid booking value | `$500.00` (4/5 paid) | `$500.00` (4/5 paid) | Naive `LEFT JOIN` inflates to **`$600.00`** (`+$100.00`) |
| **K02** Net collected by cohort | `$330.00` | **`$320.00`** (`-$10.00` via late `R3`) | 1 Jan cohort drops `$280.00 → $270.00` |
| **K03** 10 Jan CARD net cash flow | `-$20.00` | **`-$30.00`** (13 Jan flow = `$0.00`) | Negative daily cash preserved, never equated to cohort |
| **K04 / K05** Payment / Conversion | `66.67%` (`4/6`) / `80.00%` (`4/5`) | `66.67%` (`4/6`) / `80.00%` (`4/5`) | Exact `P2` replay in B audited without double-counting |
| **K08** Mean refund resolution | `3.00 hrs` (`21,600s / 2`) | `3.00 hrs` (`32,400s / 3`) | `R_FAIL` excluded (`effective_refund_cents = 0`) |
| **K09 / K10** Cancel / Delay rate | `33.33%` (`1/3`) / `50.00%` (`1/2`) | `33.33%` (`1/3`) / `50.00%` (`1/2`) | Cancelled leg `F2` excluded from delay denominator (`—`) |
| **K11** Repeat customer rate | `33.33%` (`1/3`, `C1` BASIC + GOLD) | `33.33%` (`1/3`, 1 Jan = `0/2`) | `dim_customer` SCD2 boundary exact to 1 µs |
| **Batch C** Gate outcome | — | Active **B** preserved untouched | Blocked at **`T10 OVER_REFUND`** (`P2`: `$110.00 > $100.00`, exit 3) |

## Quick Start (Offline After Lock Sync)

**Bootstrap prerequisites (one-time):** 64-bit **Python 3.11** (`>=3.11,<3.12`) and **`uv 0.14.0`**. The locked environment stays inside the project virtual environment.

```powershell
uv sync --locked
uv run --locked --offline travel-dwh doctor
uv run --locked --offline travel-dwh demo
uv run --locked --offline travel-dwh verify --dataset golden
```

After running `demo`, double-click [`dashboard/index.html`](dashboard/index.html) directly in any browser (zero local server, zero CDN requests, zero runtime database dependency).

## Documentation & Evidence Index

| Resource | Purpose |
|---|---|
| [`dashboard/index.html`](dashboard/index.html) | Portable offline single-file HTML dashboard (Overview, Payments & Refunds, Flight Operations, Pipeline Health) |
| [docs/demo.md](docs/demo.md) | Reviewer walkthrough, real Chrome 158 1440px/390px screenshots, and isolated mutation exercise |
| [docs/requirements.md](docs/requirements.md) | Business requirements (`BR01`–`BR07`), operating objectives (`N01`–`N06`), and simulation assumptions |
| [docs/sources.md](docs/sources.md) | Golden deliveries, deterministic `sim-v2` generator (10k small & 100k medium verified), and verified Jan 2025 US DOT BTS integration |
| [docs/model.md](docs/model.md) | Schema registry, star-constellation ERD, SCD2 boundaries, dbt model graph, and lineage links |
| [docs/metrics.md](docs/metrics.md) | Authoritative metric contracts (`K01`–`K12`), date-role separation, and zero-denominator rules |
| [docs/test-matrix.md](docs/test-matrix.md) | Complete `T01`–`T28` + P1/P2 quality gate traceability to real collected `pytest` nodes and `dbt` tests |
| [docs/review-example.md](docs/review-example.md) | Automated 17-item evidence-backed warehouse release review (Section 1: A→B including Item 15 `PASS`, Section 2: Rejected C) |
| [docs/runbook.md](docs/runbook.md) | CLI reference, atomic publication/rollback protocol, scheduled 6-stage protocol, incident triage, and CI workflow policy |
| [docs/benchmark.md](docs/benchmark.md) | Measured 100k `medium` equivalent workload benchmarks (`Q1` `16.63x`, `Q2` `1.06x` / `1.22x` dbt, `Q3` `0.72x` with `95.6%` byte reduction) |
| [orchestration/README.md](orchestration/README.md) | Six-stage CLI protocol (`ingest → validate → build → reconcile → publish → report`) and Apache Airflow `3.4.1` DAG verification |
| [cloud/README.md](cloud/README.md) | Offline BigQuery serving package (`travel-dwh export --target bigquery`), Parquet type mapping, zero-DML DDL, and 100 MiB cost cap |
| [cloud/looker.md](cloud/looker.md) | Offline Looker Studio visual parity map, separate date roles, `K11` suppression, billing caveat, and optional live validation checklist |

## Architecture at a Glance

```mermaid
flowchart LR
    G[Golden CSVs / sim-v2 / BTS Jan 2025] --> I[Python Intake & Sealed Manifests]
    I --> A[Admission, Replay & Quarantine]
    I --> O[Independent Raw Oracle]
    A --> D[Private Candidate DuckDB + dbt Core]
    D --> Q{Quality Gates T01-T28 & T16 Parity}
    O --> Q
    Q -->|Fail e.g. Batch C T10| X[Quarantine + Run Journal · Active Pointer Preserved]
    Q -->|Pass| F[Freeze Release + Atomic current.json Swap]
    F --> H[Static Offline dashboard/index.html, 17-Item Review & BigQuery Parquet Export]
```

## Verification Scope & Honest Limitations

| Scope | Status | Evidence |
|---|---|---|
| **Core offline suite (Windows x86_64)** | **Verified locally** | Python 3.11.9 x64, `duckdb 1.4.5`, `dbt-core 1.10.23`, `dbt-duckdb 1.10.1`: **88/89** collected pytest nodes passed, 1 environment-specific skip, 0 failures, `ruff check .` clean |
| **Offline Browser UI** | **Verified locally** | Headless Chrome 158 + Playwright over `file://` with strict non-file route blocking (`0` network requests, `0` console/page errors), `scrollWidth=390` at 390px, 1440px & 390px captures verified on final `dashboard/index.html` |
| **P1 Public BTS & Bounded Scale** | **Verified locally** | Official Jan 2025 US DOT BTS (`539,747` flights + `10,000` linked `sim-v2` bookings, `--compare-full` PASS), `synmedium` (`100,000` bookings, SQLite disk-backed raw oracle, `--compare-full` PASS, `525 MiB` footprint), and `p1_partition_replace` parity verified |
| **P1 Linux Orchestration** | **Verified locally** | Isolated Apache Airflow `3.4.1` venv (`pip check` clean, **4/4** `orchestration/tests` passed, real `airflow dags test travel_dwh_daily 2025-01-12` `state=success` publishing all 6 sealed stage receipts) |
| **P1 Equivalent Benchmarks (`Q1`–`Q3`)** | **Verified locally** | Controlled 24-trial `medium` (100k bookings, seed 42, `complete=true`, `parity_ok=true`): **Q1** `16.63x`, **Q2** `1.06x` total (`1.22x` dbt-only), **Q3** `0.72x` (`95.6%` byte reduction, small-file overhead explained) — see [docs/benchmark.md](docs/benchmark.md) |
| **Offline cloud preparation** | **Verified locally** | Offline BigQuery Parquet export (`5` tables, strict `INT64`/`DATE`/`TIMESTAMP`/`STRING` mapping, zero DML, 100 MiB cap) and Looker Studio field/checkpoint parity verified offline via `pytest -q -m cloud` |
| **Hosted GitHub Actions CI** | **Not yet run** | [`.github/workflows/ci.yml`](.github/workflows/ci.yml) authored & validated locally (`ubuntu-latest` + `windows-latest`, SHA-pinned, T28 upload gate); hosted execution pending CI run on GitHub |
| **1M `scale` Preset Experiment** | **Not executed** | Configured & preflight-gated (`TRAVEL_DWH_ALLOW_SCALE=1`) as an opt-in manual experiment; no million-row runtime is claimed |
| **Live cloud validation** | **Not run** | No remote GCP credentials, billing activation, or live BigQuery/Looker Studio jobs executed |

## Acknowledgements & Inspiration

Design patterns and educational inspiration include these public references:

- [Luke Barousse](https://www.youtube.com/watch?v=1Bf049kXV2g) — foundational dbt modeling and documentation patterns
- [Data with Jay](https://www.youtube.com/watch?v=9PxRPulvLCg) — local scheduling and orchestration patterns
- Evidence-first release review practices inform the independent 17-item checklist in [`docs/review-example.md`](docs/review-example.md).

All golden fixtures, schemas, independent reconciliation oracle, simulator (`sim-v2`), tests, and offline dashboard code in this repository were authored independently with zero proprietary assets or employer endorsement.
