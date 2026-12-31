# Test matrix and quality gate traceability (T01–T28)

This page maps every control ID and suite policy to real, collected `pytest` node IDs and `dbt` test definitions in this repository.

> **Verification scope distinction:** Local Linux x86_64 execution and `.github/workflows/ci.yml` syntax/security validation are verified locally on this workstation. Hosted GitHub Actions runs (including `windows-latest`) are reported separately once executed in GitHub Actions; authoring the workflow does not claim hosted CI completion.

## Pytest marker registry

Registered in [pyproject.toml](../pyproject.toml) with `--strict-markers`:

- **Suite markers:** `unit`, `integration`, `regression`, `ui`, `bts`, `scale`, `airflow`, `cloud`
- **Suite selection:** use the suite markers listed above or run the complete offline command below.
- **Default offline P0 suite:** `uv run --locked --offline pytest -q` (zero skips or xfails masking P0; heavy scale, real BTS downloads, Airflow runtime, and live cloud remain opt-in).

## Control registry mapping (T01–T28)

| Check ID | Scope | Stable reason | Collected pytest node IDs | dbt test / artifact | Negative witness |
|---|---|---|---|---|---|
| **T01** | C | `SCHEMA_INVALID` | `tests/unit/test_contracts_and_identity.py::test_invalid_wire_types_float_money_naive_ts_and_duplicate_headers`<br>`tests/integration/test_landing_and_manifests.py::test_tampered_file_missing_file_and_crash_before_seal_detected` | Staging source contracts (`config/contracts/v1/*.yml`) | Float currency, naive timestamp, duplicate header, tampered/missing raw file |
| **T02** | C | `KEY_INVALID` | `tests/integration/test_admission.py::test_golden_a_and_b_admission_exact_t02_t03_t17_counts`<br>`tests/integration/test_financial_marts.py::test_financial_marts_match_golden_a_and_b_literals_exactly` | `warehouse/tests/test_t02_mart_composite_keys_unique.sql` + dbt `unique` / `not_null` | Duplicate target key, missing primary ID quarantined at admission |
| **T03** | C/S | `REPLAY_MISMATCH` | `tests/unit/test_golden_fixtures.py::test_golden_p2_replay_is_byte_equal_and_c_vs_c2_r4_differ`<br>`tests/integration/test_admission.py::test_golden_a_and_b_admission_exact_t02_t03_t17_counts`<br>`tests/integration/test_admission.py::test_within_batch_exact_duplicate_conflicting_first_group_and_missing_id` | `staging.src_payments` (6 unique winners vs 7 physical rows in A+B) | Byte-equal P2 replay in golden B and within-batch P6 duplicate |
| **T04** | C | `KEY_CONFLICT` | `tests/integration/test_landing_and_manifests.py::test_immutable_retry_reuse_and_modified_sealed_id_rejection`<br>`tests/integration/test_admission.py::test_mutated_p2_in_batch_b_triggers_t04_conflict_and_preserves_a_winner`<br>`tests/integration/test_admission.py::test_within_batch_exact_duplicate_conflicting_first_group_and_missing_id` | Admission disposition log (`KEY_CONFLICT`) | Modified sealed batch ID, mutated P2 amount in B, conflicting new key group P99 |
| **T05** | C | `ORPHAN` | `tests/integration/test_dimensions.py::test_missing_customer_predecessor_and_orphan_promo_block_t12_t13`<br>`tests/integration/test_facts.py::test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges` | `warehouse/tests/test_t05_date_spine_continuity.sql` + dbt `relationships` | Missing dimension lookup, orphan promotion reference |
| **T06** | C | `INVALID_STATE` | `tests/integration/test_facts.py::test_malformed_state_and_inconsistent_flight_flag_caught_by_t06_t14` | `warehouse/tests/test_t06_booking_event_state_machine.sql` | Duplicate PAID event / invalid booking transition sequence |
| **T07** | C | `PRICE_INVALID` | `tests/unit/test_synthetic_generator.py::test_presets_bounds_validation_and_tag_registry`<br>`tests/integration/test_facts.py::test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges` | `warehouse/tests/test_t07_booking_price_rules.sql` | Excess discount, payable offset, non-USD currency |
| **T08** | C | `CAPTURE_INVALID` | `tests/unit/test_raw_controls.py::test_raw_controls_match_golden_a_literals`<br>`tests/integration/test_facts.py::test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges` | `warehouse/tests/test_t08_payment_capture_rules.sql` | Failed capture nonzero or >1 successful capture per booking |
| **T09** | C | `REFUND_INVALID` | `tests/integration/test_facts.py::test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges` | `warehouse/tests/test_t09_refund_validity_rules.sql` | `R_FAIL` effective_refund_cents=0, refund on failed payment blocked |
| **T10** | C | `OVER_REFUND` | `tests/unit/test_raw_controls.py::test_raw_controls_catch_c_over_refund_and_accept_c2_exact_cap`<br>`tests/integration/test_facts.py::test_isolated_golden_c_stops_on_t10_over_refund_with_traceable_p2`<br>`tests/regression/test_recovery_and_rollback.py::test_full_lifecycle_a_b_replay_c_c2_rollback_and_forward_replay` | `warehouse/tests/test_t10_over_refund_cap.sql` | Golden C R4=8000 pushes P2 to 11000 > 10000 (exit 3); C2 R4=7000 passes exact cap |
| **T11** | C | `TIME_INVALID` | `tests/integration/test_freshness_and_quarantine.py::test_missing_feed_boundary_receipt_and_delivery_gap_block`<br>`tests/integration/test_facts.py::test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges` | `warehouse/tests/test_t11_transaction_time_order.sql` | Receipt timestamp equal to cutoff boundary, out-of-order transaction instants |
| **T12** | C/S | `HISTORY_INVALID` | `tests/integration/test_dimensions.py::test_conformed_dimensions_golden_a_scd2_boundary_and_sentinel`<br>`tests/integration/test_dimensions.py::test_missing_customer_predecessor_and_orphan_promo_block_t12_t13`<br>`tests/regression/test_incremental_impact.py::test_incremental_late_customer_tier_rekeys_b1_and_matches_full_build` | `warehouse/tests/test_t12_customer_scd2_intervals.sql`<br>`warehouse/tests/test_t12_booking_asof_customer_coverage.sql` | 1 µs before C1 GOLD transition, missing predecessor version, retroactive Dec 15 GOLD re-key |
| **T13** | C | `PROMO_INVALID` | `tests/integration/test_dimensions.py::test_conformed_dimensions_golden_a_scd2_boundary_and_sentinel`<br>`tests/integration/test_dimensions.py::test_missing_customer_predecessor_and_orphan_promo_block_t12_t13` | `warehouse/tests/test_t13_promotion_validity_and_coverage.sql` | Null promo mapped to `NO_PROMO` sentinel; orphan/expired promo rejected |
| **T14** | C/S | `FLIGHT_INVALID` | `tests/integration/test_facts.py::test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges`<br>`tests/integration/test_facts.py::test_malformed_state_and_inconsistent_flight_flag_caught_by_t06_t14` | `warehouse/tests/test_t14_flight_operation_rules.sql` | Delay edge values (−5, 0, 14, 15, null, cancelled, diverted) and inconsistent `arr_del15` |
| **T15** | C/S | `FLIGHT_GRAIN` | `tests/integration/test_operations_marts.py::test_operations_and_impact_marts_golden_b_exact_and_repeat_c1`<br>`tests/integration/test_operations_marts.py::test_unbooked_cancelled_flight_and_zero_denominator_delay_rate` | `warehouse/tests/test_t15_flight_grain_exact.sql`<br>`warehouse/tests/test_t15_mart_flight_daily_grain.sql` | F1 with 2 bookings counted as 1 leg; unbooked leg retained in `mart_flight_daily` only |
| **T16** | C | `TOTAL_MISMATCH` | `tests/unit/test_raw_controls.py::test_swapped_group_mutation_caught_despite_identical_grand_total`<br>`tests/regression/test_reconciliation_and_fanout.py::test_reconciliation_fanout_600_vs_500_exposures_and_perturbations`<br>`tests/regression/test_quality_gate.py::test_offline_enforcement_hygiene_and_mutated_control_rejection` | `warehouse/tests/test_t16_booking_economics_balance.sql`<br>`warehouse/tests/test_t16_marts_financial_reconciliation.sql` | Group-swap with equal grand total, deleted cashflow row, 1-cent raw perturbation |
| **T17** | C | `ROW_IMBALANCE` | `tests/integration/test_admission.py::test_within_batch_exact_duplicate_conflicting_first_group_and_missing_id`<br>`tests/integration/test_freshness_and_quarantine.py::test_replacement_validation_and_non_double_counted_quarantine` | Admission accounting (`physical = accepted + replay + quarantined`) | Multi-violation row counted once in quarantine; exact balance `10 = 6 + 1 + 3` |
| **T18** | S | `AMOUNT_COLLAPSE` | `tests/unit/test_raw_controls.py::test_identical_amounts_and_r3_1500_isolated_mutation`<br>`tests/regression/test_reconciliation_and_fanout.py::test_t18_equal_amount_counterexample_proves_sum_distinct_is_wrong` | `warehouse/analyses/fanout_demo.sql` | Two distinct USD 100 captures total 200 vs erroneous `SUM(DISTINCT)` 100 |
| **T19** | C/S | `ZERO_DENOMINATOR` | `tests/integration/test_operations_marts.py::test_unbooked_cancelled_flight_and_zero_denominator_delay_rate`<br>`tests/integration/test_dashboard_and_health.py::test_real_renderer_golden_a_b_c_health_and_t27_t28` | `warehouse/macros/canonical.sql` (`safe_ratio`) + `dashboard/assets/app.js` | All-cancelled flight day produces NULL / em dash `—` with sample count |
| **T20** | S | `LATE_EVENT_MISSED` | `tests/integration/test_financial_marts.py::test_financial_marts_match_golden_a_and_b_literals_exactly`<br>`tests/regression/test_incremental_impact.py::test_incremental_a_to_b_matches_fresh_full_build_and_handles_empty_delta` | Golden A→B cohort restatement (Jan 1) & cashflow (Jan 10 `-3000`, Jan 13 zero rows) | Late R3 restates Jan 1 cohort and Jan 10 cashflow without mutating receipt day Jan 13 |
| **T21** | S | `REPLAY_CHANGED` | `tests/regression/test_recovery_and_rollback.py::test_full_lifecycle_a_b_replay_c_c2_rollback_and_forward_replay`<br>`tests/integration/test_cli_demo_run_report.py::test_repeating_demo_unowned_export_guard_and_report_repair` | Pointer generation & `business_digest` invariance | Exact B replay returns `NO_OP` with identical digest, generation, and watermark |
| **T22** | S/V | `PARITY_MISMATCH` | `tests/regression/test_incremental_impact.py::test_incremental_a_to_b_matches_fresh_full_build_and_handles_empty_delta`<br>`tests/regression/test_verify_and_backfill.py::test_verify_compare_full_excludes_c_and_backfill_1_to_10_jan_with_outside_deps_and_cli` | Bidirectional `EXCEPT ALL` across all 19 business relations | Corrupted candidate mart row fails `PARITY_MISMATCH` (exit 5); Jan 1–10 backfill expands Jan 11 dep |
| **T23** | S | `UNSAFE_RELEASE` | `tests/integration/test_lock_and_journal.py::test_concurrent_writer_lock_serializes_two_processes_and_handles_stale_owner`<br>`tests/integration/test_publication_boundary.py::test_publication_boundary_blocks_absent_renderer_c_crash_stale_gen_and_tamper` | Publication boundary & writer OS lock | Pre-replace crash, stale parent generation, tampered release file, active writer lock |
| **T24** | S | `RECOVERY_FAILED` | `tests/regression/test_recovery_and_rollback.py::test_full_lifecycle_a_b_replay_c_c2_rollback_and_forward_replay`<br>`tests/regression/test_recovery_and_rollback.py::test_post_commit_crash_repairs_once_and_transient_retry_budget` | Rollback, forward replay & single post-commit repair | Isolated C2→rollback to B→forward C2; post-commit crash repairs once; 3-attempt transient retry |
| **T25** | C | `FEED_MISSING` | `tests/integration/test_freshness_and_quarantine.py::test_on_time_exact_2h_and_2h_plus_1s_manifest_lateness`<br>`tests/integration/test_freshness_and_quarantine.py::test_missing_feed_boundary_receipt_and_delivery_gap_block` | Manifest freshness validator (`FEED_LATE` WARN >2h; missing/gap blocks) | 2h+1s complete manifest warns only; missing feed or cutoff gap blocks |
| **T26** | S | `AUTOMATION_FAILED` | `tests/test_bootstrap.py::test_cli_unknown_argument_returns_exit_code_2`<br>`tests/unit/test_config_and_doctor.py::test_doctor_valid_local_profile_with_spaces_and_no_db_mutation`<br>`tests/integration/test_cli_demo_run_report.py::test_practice_fixture_override_guards_and_r3_1500_exercise`<br>`tests/regression/test_quality_gate.py::test_ci_workflow_schema_security_matrix_and_offline_gates` | CLI exit contract (0/2/3/4/5) + `.github/workflows/ci.yml` | Bad CLI args exit 2, standalone C exit 3, lock contention exit 4, unowned export exit 5 |
| **T27** | C/S/V | `DASHBOARD_MISMATCH` | `tests/integration/test_dashboard_and_health.py::test_real_renderer_golden_a_b_c_health_and_t27_t28` | Embedded HTML payload vs read-only DuckDB SQL + browser UI suite checks | 1-cent HTML payload tamper fails T27; 600-booking bounded snapshot matches exact K11 |
| **T28** | C/V | `UNSAFE_ARTIFACT` | `tests/integration/test_dashboard_and_health.py::test_t28_canaries_xss_escaping_blank_and_bounded_synthetic_sample`<br>`tests/integration/test_review_generator.py::test_17_item_review_detects_missing_lineage_and_benchmark_and_c_incident`<br>`tests/regression/test_quality_gate.py::test_offline_enforcement_hygiene_and_mutated_control_rejection` | `scan_artifact_hygiene_t28` on HTML, review & CI upload stage | Secret/token/home-path/CDN canaries rejected; `</script>` escaped safely |

## Source readiness subchecks

| Subcheck | Applicable mode | Mapped node ID / status |
|---|---|---|
| `T01.bts_provenance` | Public BTS (P1) | `tests/integration/test_bts_adapter.py::test_bts_negative_mutations_and_corrupt_archives_rejected`<br>`tests/integration/test_bts_adapter.py::test_mocked_http_acquisition_retries_blocks_bad_redirect_and_verifies_reuse` |
| `T04.leg_identity` | Flight preflight (P1) | `tests/integration/test_bts_adapter.py::test_bts_negative_mutations_and_corrupt_archives_rejected` |
| `T14.flight_population` | Public BTS (P1) | `tests/integration/test_bts_adapter.py::test_authored_zz_fixture_preflight_companion_and_full_bts_linked_pipeline` |
| `T17.coverage` | All modes | `tests/integration/test_synthetic_small.py::test_small_preset_10000_bookings_rechunking_and_ab_independent_controls` |
| `T20.delivery` | Generated (`sim-v2`) | `tests/integration/test_synthetic_small.py::test_small_preset_10000_bookings_rechunking_and_ab_independent_controls` |
| `T21.generator` | Generated (`sim-v2`) | `tests/unit/test_synthetic_generator.py::test_chunk_size_invariance_seed_isolation_and_branch_edges` |
| `T25.period` | Public BTS (P1) | `tests/integration/test_bts_adapter.py::test_authored_zz_fixture_preflight_companion_and_full_bts_linked_pipeline` |
| `T28.provenance` | Published assets | `tests/regression/test_quality_gate.py::test_offline_enforcement_hygiene_and_mutated_control_rejection` |

## P1 & Offline P2 Suite Coverage (–)

| Area | Suite | Collected Test Nodes | Scope |
|---|---|---|---|
| **BTS Adapter & Acquisition** |  | `tests/integration/test_bts_adapter.py` (`3` nodes) | Local Linux (fixture + real Jan 2025 BTS `539,747` flights) |
| **Bounded Scale & SQLite Raw Oracle** |  | `tests/integration/test_scale_controls.py` (`2` nodes) | Local Linux (`synmedium` 100k `--compare-full` PASS; 1M `scale` opt-in) |
| **P1 Whole Day-Partition Replace** |  | `tests/regression/test_partition_replace.py` (`2` nodes) | Local Linux (golden parity, moved/vanished group removal, 0-row recomputation) |
| **Scheduled 6-Stage CLI Protocol** |  | `tests/integration/test_scheduled_stages.py` (`3` nodes) | Local Linux (6-stage chain, stale parent exit 5, post-commit report repair) |
| **Apache Airflow 3.4.1 Integration** |  | `orchestration/tests/test_dag_integrity.py` (`4` nodes, isolated Airflow venv) | Isolated Linux Airflow `3.4.1` (`pip check`, 4/4 tests, `airflow dags test` success) |
| **Q1/Q2/Q3 Benchmarks** |  | `tests/regression/test_benchmarks.py` (`2` nodes) | Local Linux (protocol guards + 24-trial `medium` 100k verified) |
| **Offline BigQuery Serving Package** |  | `tests/integration/test_cloud_export.py` (`2` nodes) | Local offline Parquet round-trip, `INT64`/`DATE`/`TIMESTAMP` map, zero DML |
| **Offline Looker Studio Parity** |  | `tests/integration/test_looker_parity.py` (`2` nodes) | Local offline visual field resolution, `K11` suppression, golden B checkpoints |

## Reproduction commands

```powershell
# Locked offline core test suite (90 tests) + lint
uv run --locked --offline ruff check .
uv run --locked --offline pytest -q

# Full local CI equivalent (use an isolated temp --data-root if preserving local var/)
uv run --locked --offline travel-dwh doctor
uv run --locked --offline travel-dwh demo
uv run --locked --offline travel-dwh verify --dataset golden --compare-full
uv run --locked --offline travel-dwh backfill --dataset golden --from 2025-01-01 --to 2025-01-10
uv run --locked --offline travel-dwh verify --dataset golden --compare-full
uv run --locked --offline travel-dwh export --dataset golden --target bigquery
uv run --locked --offline travel-dwh report --dataset golden
uv run --locked --offline travel-dwh run --mode synthetic --preset small --seed 42 --dataset syn42
uv run --locked --offline travel-dwh run --mode synthetic --preset small --seed 42 --dataset syn42
uv run --locked --offline travel-dwh verify --dataset syn42 --compare-full
```
