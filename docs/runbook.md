# Operations Runbook, CLI Reference, and Incident Recovery

> This page documents the CLI contract, state transitions, atomic publication, monitoring, CI policy, and recovery procedures.

## CLI Command Reference & Exit Codes

- `0` — Verified success or idempotent `NO_OP`
- `2` — Usage, configuration, or invalid parameter combination
- `3` — Deterministic contract or business-rule rejection (e.g., `T10 OVER_REFUND` on Batch C)
- `4` — Transient lock contention or retryable I/O error
- `5` — Execution, parity, integrity, or unowned-export failure

| Command | Purpose | Implementation |
|---|---|---|
| `travel-dwh doctor` | Validate Python 3.11 x64, locked packages, writable paths, disk floor, RAM headroom, and writer locks | [`src/travel_dwh/doctor.py`](../src/travel_dwh/doctor.py) |
| `travel-dwh demo` | Safe repeatable golden A → B → replay B (`NO_OP`) → rejected C (`T10`) + export `dashboard/index.html` & `docs/review-example.md` | [`src/travel_dwh/batch/runner.py`](../src/travel_dwh/batch/runner.py) |
| `travel-dwh run --mode golden --dataset <id> --batch <A\|B\|C\|C2>` | Run one explicit golden batch (supports `--fixture-root` for isolated practice datasets only) | [`src/travel_dwh/batch/runner.py`](../src/travel_dwh/batch/runner.py) |
| `travel-dwh run --mode synthetic --preset small --seed 42 --dataset syn42` | Deterministic `sim-v2` A→B sequence and verification | [`src/travel_dwh/sources/synthetic.py`](../src/travel_dwh/sources/synthetic.py) |
| `travel-dwh verify --dataset <id> [--compare-full]` | Verify active release SHA-256 inventory, raw controls, and optional full-rebuild bidirectional `EXCEPT ALL` parity (never repoints) | [`src/travel_dwh/batch/backfill.py`](../src/travel_dwh/batch/backfill.py) |
| `travel-dwh backfill --dataset <id> --from YYYY-MM-DD --to YYYY-MM-DD` | Recompute affected dates plus transitive out-of-window dependencies against active cutoff | [`src/travel_dwh/batch/backfill.py`](../src/travel_dwh/batch/backfill.py) |
| `travel-dwh retry --dataset <id> --batch <id>` | Replay a sealed batch from immutable inputs with bounded transient retries (stops on deterministic exit 3) | [`src/travel_dwh/batch/retry.py`](../src/travel_dwh/batch/retry.py) |
| `travel-dwh rollback --dataset <id> --release <ancestor_id> --reason "<text>"` | Repoint `current.json` under dataset OS lock to an intact ancestor release (advances generation) | [`src/travel_dwh/publish/recovery.py`](../src/travel_dwh/publish/recovery.py) |
| `travel-dwh report --dataset <id>` | Rebuild `dashboard/index.html`, `mart_run_health`, and `docs/review-example.md` strictly from pinned release + journal | [`src/travel_dwh/report/export.py`](../src/travel_dwh/report/export.py) |
| `travel-dwh stage --dataset <id> --run-id <id> --step <step> --cutoff <utc>` | Execute one serialized stage (`ingest`→`validate`→`build`→`reconcile`→`publish`→`report`) with sealed receipts & parent-generation verification | [`src/travel_dwh/batch/stages.py`](../src/travel_dwh/batch/stages.py) |

## Quick Recovery Patterns

- **Blocked batch (`T10 OVER_REFUND`, exit 3):** Do not retry blindly. Active release `B` remains untouched. Inspect `var/datasets/<id>/quarantine/<run_id>/quarantine.json` and `docs/review-example.md`. Deliver a corrected full replacement bundle (`C2`) under a new batch ID referencing `C` in an isolated recovery workspace.
- **Post-commit export interruption:** Inspect `current.json` first; run `uv run --locked --offline travel-dwh report --dataset <id>` to reconcile missing derived artifacts without double-loading source batches.
- **Rollback & forward replay:** Execute `travel-dwh rollback --dataset <id> --release <verified_ancestor> --reason "<audit reason>"`. Verify via `travel-dwh verify --dataset <id> --compare-full`.
- **Airflow DAG failure:** Check `var/datasets/<id>/audit/airflow_incidents.jsonl` and `runs/<run_id>/stages/*.json`. Transient lock/I/O exit `4` retries up to 2 times (3 attempts total); deterministic exit `2`/`3`/`5` fails immediately via `AirflowFailException` while keeping the `report` leaf unrun so the DAG run fails visibly.

## CI & Orchestration Status

- **P0 GitHub Actions workflow:** [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) (`ubuntu-latest` + `windows-latest`, read-only `contents`, commit-SHA-pinned actions, offline execution, T28 scan gating 7-day diagnostic uploads). Local Linux x86_64 equivalent verified; hosted GitHub Actions run remains external until triggered.
- **P1 Airflow integration (verified):** [`orchestration/dags/travel_dwh_daily.py`](../orchestration/dags/travel_dwh_daily.py) and [`orchestration/tests/test_dag_integrity.py`](../orchestration/tests/test_dag_integrity.py) verified locally in an isolated Linux Apache Airflow `3.4.1` environment (`pip check`, `pytest orchestration/tests`, and `airflow dags test travel_dwh_daily 2025-01-12` all passed). See [`orchestration/README.md`](../orchestration/README.md).
