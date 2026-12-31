# Data Sources, Provenance, and Deterministic Simulation

> This page records source modes, provenance, deterministic simulation, and the BTS acquisition procedure.

## Active Modes and Provenance Labels

All modes materialize the exact same seven version-1 feeds (`flights`, `customer_versions`, `promotions`, `bookings`, `payments`, `refunds`, `booking_events`) defined in [`config/contracts/v1/`](../config/contracts/v1/). Modes are never mixed inside a single dataset identity.

| Mode | `source_system` Label | Implementation | Current Status |
|---|---|---|---|
| **Golden** | `GOLDEN` | Hand-authored CSVs under [`tests/fixtures/golden/`](../tests/fixtures/golden/) (`A`, `B`, `C`, `C2`) + literals in [`tests/expected/`](../tests/expected/) | **Verified (P0)** — A (34 rows), B (+2 physical / +1 unique), C (blocked `T10 OVER_REFUND`), C2 (isolated exact cap) |
| **Synthetic (`sim-v2`)** | `SIMULATOR` | [`config/presets.yml`](../config/presets.yml), [`src/travel_dwh/sources/synthetic.py`](../src/travel_dwh/sources/synthetic.py) | **Verified (`small`, 10,000 bookings)** — `syn42` A→B + replay verified offline; `medium`/`scale` controls documented and gated|
| **BTS Public Flight Snapshot (P1)** | `BTS` (flights) + `SIMULATOR` (commercial) | [`config/bts_headers.yml`](../config/bts_headers.yml), [`src/travel_dwh/sources/acquisition.py`](../src/travel_dwh/sources/acquisition.py), [`src/travel_dwh/sources/bts.py`](../src/travel_dwh/sources/bts.py) | **Acquired & Verified (public snapshot)** — Official Jan 2025 PREZIP (`27,108,664` bytes, `539,747` unique legs, `16,312` cancelled, `1,166` diverted, 31/31 days, 0 conflicts) |
| **BTS Authored Fixture (P1)** | `BTS_FIXTURE` (flights) + `SIMULATOR` (commercial) | [`tests/fixtures/bts/`](../tests/fixtures/bts/) (2-day carrier `ZZ`) | **Verified (public fixture)** — 9 unique legs + 1 exact replay + full negative mutation suite |

## Official BTS January 2025 Acquisition Provenance (public source)

- **Source URL:** `https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_1.zip` (US DOT Bureau of Transportation Statistics, Table `FGJ`, January 2025, all reporting carriers, all US domestic records)
- **Archive SHA-256:** `868387dcedaef1b8d8392e608e642219fde50d594c3cf2094aec858167629ccf` (`27,108,664` bytes, `Last-Modified: Thu, 08 May 2025 14:59:27 GMT`)
- **CSV Member:** `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2025_1.csv` (`243,177,378` expanded bytes, CRC32 `33f841f7`, decoded SHA-256 `d7c7d59452cad1215d9605e8ff350a4bad7282750765084fe57928a5ad275453`, header SHA-256 `8c8ad7e06645dae0dc88a9ae1c0851f8867a1673bfd066318e18428e97251cbe`)
- **Verified Census:** `539,747` unique scheduled legs across all 31 days (`2025-01-01`..`2025-01-31`), `0` replays, `0` key conflicts, `16,312` cancelled, `1,166` diverted, `522,269` eligible arrivals (`98,130` delayed ≥15 min, `0` unknown delay) — exact match to US DOT's January 2025 reporting-carrier monthly summary.
- **Reproduction commands:**
  ```powershell
  # Automated online acquisition + companion sealing (stored locally under gitignored data/inbox/)
  uv run travel-dwh acquire-bts --period 2025-01 --output "data/inbox/bts-2025-01.zip"

  # Or inspect manually downloaded local bytes offline without network requests:
  uv run --locked --offline travel-dwh acquire-bts --period 2025-01 --input "data/inbox/bts-2025-01.zip" --variant PREZIP --source-url "https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_1.zip"

  # Run BTS-linked warehouse build + full-rebuild parity verification
  uv run --locked --offline travel-dwh run --mode bts --input "data/inbox/bts-2025-01.zip" --dataset bts202501 --seed 42
  uv run --locked --offline travel-dwh verify --dataset bts202501 --compare-full
  ```

## Provenance Guardrails

- Commercial transactions (bookings, payments, refunds, customer tiers, promotions) are **always fictional synthetic data**, even when paired with public BTS schedules in P1.
- Physical RAW Parquet chunk size (`--chunk-size`) never changes logical CSV bytes, `batch_hash`, or business results (proven across chunk sizes `1`, `997`, and `10000` in [`tests/unit/test_synthetic_generator.py`](../tests/unit/test_synthetic_generator.py)).
- Raw downloaded BTS archives (local-only) are stored locally under gitignored `data/inbox/` with an immutable `.metadata.json` companion and are never committed to the repository.
