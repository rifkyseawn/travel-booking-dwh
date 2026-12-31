"""End-to-end single-batch execution engine, exact NO_OP replay, and bounded transient retries (T21, T23, T24)."""

from __future__ import annotations

import datetime as dt
import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.batch.context import PinnedPointer, StaleGenerationError, create_run_context
from travel_dwh.batch.dbt import (
    DbtInvocationResult,
    generate_run_profile,
    invoke_dbt,
    prepare_candidate_db,
)
from travel_dwh.batch.impact import compute_delta_impact_plan
from travel_dwh.batch.journal import RunJournal
from travel_dwh.batch.lock import DatasetLock, WriterLockError
from travel_dwh.checks.reconcile import ReconciliationReport, reconcile_candidate_against_raw
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    RuntimeSettings,
)
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.freshness import validate_batch_timing_and_freshness
from travel_dwh.ingest.manifest import (
    SealedBatch,
    atomic_write_json,
    load_sealed_batch,
    read_dataset_identity,
)
from travel_dwh.ingest.quarantine import reconcile_and_persist_quarantine
from travel_dwh.publish.freeze import FrozenRelease, freeze_release
from travel_dwh.publish.gate import GateEvaluation, RendererCallable, evaluate_release_gate
from travel_dwh.publish.pointer import (
    PointerCommitError,
    commit_release_pointer,
    resolve_active_release,
)
from travel_dwh.publish.recovery import (
    CrashRepairAction,
    collect_rejected_batch_ids,
    reconcile_interrupted_runs,
)


@dataclass(frozen=True)
class BatchExecutionResult:
    """Structured outcome of executing one sealed batch against a dataset."""

    run_id: str
    dataset_id: str
    batch_id: str
    status: str  # SUCCEEDED | NO_OP | FAILED
    exit_code: int
    parent_release: str | None
    release_id: str | None
    pointer: PinnedPointer | None
    frozen_release: FrozenRelease | None
    gate: GateEvaluation | None
    reconciliation: ReconciliationReport | None
    reason_code: str | None
    check_id: str | None
    quarantine_rel_path: str | None
    message: str
    repair_actions: tuple[CrashRepairAction, ...] = ()


def _parse_utc(text: str) -> dt.datetime:
    body = text[:-1] if text.endswith("Z") else text
    if "." in body:
        head, frac = body.split(".", 1)
        body = f"{head}.{frac.ljust(6, '0')}"
    return dt.datetime.fromisoformat(body).replace(tzinfo=UTC)


def _calendar_bounds(sealed_batches: list[SealedBatch]) -> tuple[str, str]:
    starts = [
        str(fm["period_start"])
        for sb in sealed_batches
        for fm in sb.feed_manifests.values()
        if fm.get("period_start")
    ]
    ends = [
        str(fm["period_end"])
        for sb in sealed_batches
        for fm in sb.feed_manifests.values()
        if fm.get("period_end")
    ]
    return (min(starts) if starts else "2025-01-01", max(ends) if ends else "2025-01-31")


def execute_sealed_batch(
    *,
    dataset_id: str,
    sealed_batch: SealedBatch,
    settings: RuntimeSettings,
    renderer: RendererCallable | None,
    operation: str = "run",
    mart_strategy: str = "p0_full",
    force_full_refresh: bool = False,
    run_docs: bool = True,
    simulate_crash_before_replace: bool = False,
    simulate_crash_after_replace: bool = False,
    transient_hook: Callable[[int], None] | None = None,
    attempt_number: int = 1,
    expected_step: dt.timedelta = dt.timedelta(days=1),
) -> BatchExecutionResult:
    """Execute admit -> classify -> build -> reconcile -> gate -> freeze -> commit for one sealed batch."""
    ctx = create_run_context(dataset_id=dataset_id, operation=operation, settings=settings)
    batch_id = sealed_batch.batch_id
    cutoff_utc = str(sealed_batch.batch_manifest["cutoff_utc"])

    try:
        lock = DatasetLock(ctx.dataset_dir, run_id=ctx.run_id, operation=operation)
        lock.acquire()
    except WriterLockError as exc:
        return BatchExecutionResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="FAILED",
            exit_code=EXIT_TRANSIENT_OR_LOCK,
            parent_release=ctx.pinned_pointer.release_id if ctx.pinned_pointer else None,
            release_id=None,
            pointer=ctx.pinned_pointer,
            frozen_release=None,
            gate=None,
            reconciliation=None,
            reason_code="WRITER_LOCKED",
            check_id="T26",
            quarantine_rel_path=None,
            message=str(exc),
        )

    try:
        repairs = tuple(reconcile_interrupted_runs(ctx.dataset_dir, settings, dataset_id=dataset_id))
        identity_doc = read_dataset_identity(ctx.dataset_dir)
        active = resolve_active_release(ctx.dataset_dir)
        parent_ptr = active[0] if active is not None else None
        parent_frozen = active[1] if active is not None else None
        parent_rel_id = parent_ptr.release_id if parent_ptr is not None else None

        journal = RunJournal(
            dataset_dir=ctx.dataset_dir,
            dataset_id=dataset_id,
            run_id=ctx.run_id,
            operation=operation,
            git_revision=ctx.git_revision,
            parameters={
                "settings": settings.to_sanitized_dict(),
                "batch_id": batch_id,
                "mart_strategy": mart_strategy,
                "attempt_number": attempt_number,
            },
            batch_id=batch_id,
            parent_release=parent_rel_id,
            data_cutoff_utc=cutoff_utc,
        )
        journal.record_step(
            stage="receive",
            status="STARTED",
            input_rows=sum(int(fm["rows"]) for fm in sealed_batch.feed_manifests.values()),
            evidence={"batch_manifest_sha256": sealed_batch.batch_manifest_sha256},
        )

        # Optional transient fault injection hook for bounded retry testing.
        if transient_hook is not None:
            transient_hook(attempt_number)

        # Exact NO_OP check (T21): if batch_id + manifest_hash already in active accepted set, return NO_OP!
        if parent_frozen is not None:
            accepted_pairs = parent_frozen.release_manifest["accepted"]
            for pair in accepted_pairs:
                if pair["batch_id"] == batch_id and pair["manifest_hash"] == sealed_batch.batch_manifest_sha256:
                    journal.record_step(
                        stage="admit",
                        status="NO_OP",
                        release_id=parent_rel_id,
                        input_rows=sum(int(fm["rows"]) for fm in sealed_batch.feed_manifests.values()),
                        duplicates=0,
                        quarantined_rows=0,
                        changed_keys=0,
                        evidence={
                            "active_release": parent_rel_id,
                            "business_digest": parent_frozen.release_manifest["business_digest"],
                            "generation": parent_ptr.generation if parent_ptr else None,
                        },
                    )
                    return BatchExecutionResult(
                        run_id=ctx.run_id,
                        dataset_id=dataset_id,
                        batch_id=batch_id,
                        status="NO_OP",
                        exit_code=EXIT_OK,
                        parent_release=parent_rel_id,
                        release_id=parent_rel_id,
                        pointer=parent_ptr,
                        frozen_release=parent_frozen,
                        gate=None,
                        reconciliation=None,
                        reason_code=None,
                        check_id=None,
                        quarantine_rel_path=None,
                        message=f"Batch '{batch_id}' already present in active release '{parent_rel_id}'; recorded NO_OP.",
                        repair_actions=repairs,
                    )

        # Load prior accepted sealed batches strictly from parent release manifest.
        accepted_sealed: list[SealedBatch] = []
        accepted_replacements: dict[str, str] = {}
        if parent_frozen is not None:
            for pair in parent_frozen.release_manifest["accepted"]:
                sb = load_sealed_batch(ctx.dataset_dir, str(pair["batch_id"]), verify=True)
                if sb.batch_manifest_sha256 != pair["manifest_hash"]:
                    raise RuntimeError(
                        f"Sealed manifest digest changed for accepted batch '{sb.batch_id}'."
                    )
                accepted_sealed.append(sb)
                if sb.batch_manifest.get("replaces_batch_id"):
                    accepted_replacements[str(sb.batch_manifest["replaces_batch_id"])] = sb.batch_id

        rejected_map: dict[str, SealedBatch] = {}
        for rej_id in collect_rejected_batch_ids(ctx.dataset_dir):
            if rej_id == batch_id or any(b.batch_id == rej_id for b in accepted_sealed):
                continue
            try:
                rejected_map[rej_id] = load_sealed_batch(ctx.dataset_dir, rej_id, verify=False)
            except Exception:
                pass

        candidate_batches = [*accepted_sealed, sealed_batch]
        parent_cutoff = (
            _parse_utc(parent_frozen.release_manifest["cutoff_utc"])
            if parent_frozen is not None
            else None
        )

        # Classify winners/replays/conflicts & validate logical freshness/timing.
        admission = classify_sealed_batches(candidate_batches, settings)
        timing = validate_batch_timing_and_freshness(
            incoming_batch=sealed_batch,
            admission_result=admission,
            parent_cutoff_utc=parent_cutoff,
            accepted_batches=accepted_sealed,
            rejected_batches=rejected_map,
            accepted_replacements=accepted_replacements,
            expected_step=expected_step,
        )

        # Decide incremental vs full build: incremental requires matching transform_hash and parent release.
        parent_db_for_copy: Path | None = None
        use_incremental = False
        if (
            not force_full_refresh
            and parent_frozen is not None
            and parent_frozen.release_manifest.get("transform_hash") == ctx.transform_hash
        ):
            parent_db_for_copy = parent_frozen.release_dir / "warehouse.duckdb"
            use_incremental = True

        in_rows = sum(
            acct.physical_rows for (bid, _), acct in admission.accounting.items() if bid == batch_id
        )
        dup_rows = sum(
            acct.replay_rows for (bid, _), acct in admission.accounting.items() if bid == batch_id
        )
        accepted_rows_batch = sum(
            acct.accepted_unique for (bid, _), acct in admission.accounting.items() if bid == batch_id
        )

        if use_incremental:
            impact_plan = compute_delta_impact_plan(
                run_id=ctx.run_id,
                parent_db=parent_db_for_copy,
                admission=admission,
                delta_batch_ids=[batch_id],
            )
            changed_keys_count = impact_plan.total_changed_keys
            impact_rows_for_dbt = impact_plan.rows
        else:
            changed_keys_count = accepted_rows_batch
            impact_rows_for_dbt = []

        counts_by_feed = {
            feed: {
                "physical": acct.physical_rows,
                "accepted": acct.accepted_unique,
                "replay": acct.replay_rows,
                "quarantined": acct.quarantined_rows,
            }
            for (bid, feed), acct in admission.accounting.items()
            if bid == batch_id
        }

        journal.record_step(
            stage="validate",
            status="RUNNING",
            input_rows=in_rows,
            duplicates=dup_rows,
            changed_keys=changed_keys_count,
            counts_by_feed=counts_by_feed,
            evidence={"late_business_events": timing.late_business_events},
        )

        # If admission or timing already has blocking errors, skip dbt build and fail cleanly with quarantine!
        dbt_parse_res: DbtInvocationResult | None = None
        dbt_build_res: DbtInvocationResult | None = None
        reconciliation: ReconciliationReport | None = None
        candidate_db = ctx.run_dir / "candidate" / "warehouse.duckdb"

        if admission.ok and timing.ok:
            candidate_db, eff_settings = prepare_candidate_db(
                run_dir=ctx.run_dir,
                sealed_batches=candidate_batches,
                dispositions=admission.dispositions,
                settings=settings,
                parent_release_db=parent_db_for_copy if use_incremental else None,
                append_batches_only=[sealed_batch] if use_incremental else None,
                impact_rows=impact_rows_for_dbt,
            )
            profiles_path = generate_run_profile(
                run_dir=ctx.run_dir, candidate_db=candidate_db, settings=settings
            )
            cal_start, cal_end = _calendar_bounds(candidate_batches)
            dbt_vars = {
                "cutoff_utc": cutoff_utc,
                "dataset_mode": identity_doc["mode"],
                "incremental_mode": use_incremental,
                "mart_strategy": mart_strategy,
                "calendar_start": cal_start,
                "calendar_end": cal_end,
            }

            dbt_parse_res = invoke_dbt(
                subcommand=["parse"],
                invocation_name="01_parse",
                run_dir=ctx.run_dir,
                profiles_dir=profiles_path.parent,
                settings=settings,
                dbt_vars=dbt_vars,
            )
            if dbt_parse_res.returncode == 0:
                dbt_build_res = invoke_dbt(
                    subcommand=["build"],
                    invocation_name="02_build",
                    run_dir=ctx.run_dir,
                    profiles_dir=profiles_path.parent,
                    settings=settings,
                    dbt_vars=dbt_vars,
                    full_refresh=not use_incremental,
                )
                if dbt_build_res.returncode == 0 and run_docs:
                    invoke_dbt(
                        subcommand=["docs", "generate"],
                        invocation_name="03_docs",
                        run_dir=ctx.run_dir,
                        profiles_dir=profiles_path.parent,
                        settings=settings,
                        dbt_vars=dbt_vars,
                    )
                if dbt_build_res.returncode == 0:
                    reconciliation, _ = reconcile_candidate_against_raw(
                        candidate_db=candidate_db,
                        sealed_batches=candidate_batches,
                        settings=settings,
                    )
            extra_ev: dict[str, Any] = {
                "effective_duckdb_settings": eff_settings,
                "use_incremental": use_incremental,
                "mart_strategy": mart_strategy,
                "late_business_events": timing.late_business_events,
                "counts_by_feed": counts_by_feed,
            }
        else:
            extra_ev = {}

        render_ctx = {
            "dataset_id": dataset_id,
            "mode": identity_doc["mode"],
            "batch_id": batch_id,
            "cutoff_utc": cutoff_utc,
            "run_id": ctx.run_id,
            "parent_release": parent_rel_id,
            "accepted_batches": [b.batch_id for b in candidate_batches],
            "dataset_dir": ctx.dataset_dir,
            "settings": settings,
            "sealed_batches": candidate_batches,
            "reconciliation": reconciliation,
        }

        gate = evaluate_release_gate(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            batch_id=batch_id,
            candidate_db=candidate_db,
            admission=admission,
            timing=timing,
            dbt_parse=dbt_parse_res,
            dbt_build=dbt_build_res,
            reconciliation=reconciliation,
            renderer=renderer,
            render_context=render_ctx,
            evidence_prefix=f"runs/{ctx.run_id}/evidence",
        )

        # Always persist check results under run evidence (even on FAILED!).
        run_checks_rel = f"runs/{ctx.run_id}/evidence/checks.json"
        atomic_write_json(
            ctx.dataset_dir / run_checks_rel,
            {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": ctx.run_id,
                "batch_id": batch_id,
                "passed": gate.passed,
                "primary_check_id": gate.primary_check_id,
                "primary_reason_code": gate.primary_reason_code,
                "checks": gate.check_records,
            },
        )

        if not gate.passed:
            # Record business rejection / quarantine (e.g., C T10 OVER_REFUND on R4).
            extra_row_issues = list(timing.row_issues)
            if gate.primary_reason_code == "OVER_REFUND":
                import duckdb as _duckdb

                over_cap_by_refund: dict[str, tuple[str, int, int]] = {}
                try:
                    _qconn = _duckdb.connect(str(candidate_db), read_only=True)
                    try:
                        _rows = _qconn.execute(
                            """
                            WITH caps AS (
                                SELECT
                                    r.payment_id,
                                    p.captured_cents,
                                    CAST(SUM(r.effective_refund_cents) AS BIGINT) AS cum_refund_cents
                                FROM facts.fact_refunds r
                                JOIN facts.fact_payments p ON r.payment_id = p.payment_id
                                WHERE r.status = 'SUCCEEDED'
                                GROUP BY r.payment_id, p.captured_cents
                                HAVING SUM(r.effective_refund_cents) > p.captured_cents
                            )
                            SELECT fr.refund_id, c.payment_id, c.cum_refund_cents, c.captured_cents
                            FROM facts.fact_refunds fr
                            JOIN caps c ON fr.payment_id = c.payment_id
                            ORDER BY fr.refund_id
                            """
                        ).fetchall()
                        for _rid, _pid, _cum, _cap in _rows:
                            over_cap_by_refund[str(_rid)] = (str(_pid), int(_cum), int(_cap))
                    finally:
                        _qconn.close()
                except _duckdb.Error:
                    over_cap_by_refund = {}

                # Identify incoming batch's refund rows for T10 quarantine accounting.
                for disp in admission.dispositions:
                    if disp.batch_id == batch_id and disp.feed == "refunds" and disp.disposition == "ACCEPTED":
                        from travel_dwh.ingest.admission import AdmissionIssue

                        ref_id_str = ""
                        try:
                            parsed_key = json.loads(disp.business_key_json)
                            if isinstance(parsed_key, list) and parsed_key:
                                ref_id_str = str(parsed_key[0])
                        except (TypeError, ValueError):
                            ref_id_str = ""
                        detail = over_cap_by_refund.get(ref_id_str)
                        if detail is not None:
                            pid, cum_cents, cap_cents = detail
                            obs_str = (
                                f"payment_id={pid} cumulative_refund_cents={cum_cents} "
                                f"(${cum_cents / 100:.2f})"
                            )
                            exp_str = f"<= captured_cap_cents={cap_cents} (${cap_cents / 100:.2f})"
                            issue_msg = (
                                f"Cumulative successful refunds on payment {pid} "
                                f"({cum_cents} cents / ${cum_cents / 100:.2f}) exceed captured cap "
                                f"({cap_cents} cents / ${cap_cents / 100:.2f})."
                            )
                        else:
                            obs_str = "over_cap"
                            exp_str = "<= captured_cents"
                            issue_msg = "Cumulative successful refunds exceed parent payment captured_cents."

                        extra_row_issues.append(
                            AdmissionIssue(
                                check_id="T10",
                                reason_code="OVER_REFUND",
                                batch_id=batch_id,
                                feed="refunds",
                                source_file=disp.source_file,
                                source_row_number=disp.source_row_number,
                                business_key=disp.business_key_json,
                                message=issue_msg,
                                observed=obs_str,
                                expected=exp_str,
                            )
                        )
            q_art = reconcile_and_persist_quarantine(
                dataset_dir=ctx.dataset_dir,
                run_id=ctx.run_id,
                admission_result=admission,
                additional_row_issues=extra_row_issues,
                batch_level_failures=timing.blocking_failures,
            )
            quar_count = sum(
                acct.quarantined_rows
                for (bid, _), acct in q_art.reconciled_accounting.items()
                if bid == batch_id
            )
            is_exec_err = gate.primary_reason_code in {"RENDERER_UNAVAILABLE", "DBT_PARSE_FAILED", "GATE_MISSING"}
            exit_code = EXIT_EXECUTION_OR_INTEGRITY if is_exec_err else EXIT_CONTRACT_OR_BUSINESS
            msg = (
                f"Batch '{batch_id}' rejected at gate {gate.primary_check_id} "
                f"({gate.primary_reason_code}); active release remains '{parent_rel_id}'."
            )
            journal.record_step(
                stage="gate",
                status="FAILED",
                release_id=None,
                input_rows=in_rows,
                duplicates=dup_rows,
                quarantined_rows=quar_count,
                changed_keys=changed_keys_count,
                reason_code=gate.primary_reason_code,
                error_summary=msg,
                counts_by_feed=counts_by_feed,
                evidence={
                    "checks_path": run_checks_rel,
                    "quarantine_path": q_art.evidence_rel_path,
                    "primary_check_id": gate.primary_check_id,
                    "primary_reason_code": gate.primary_reason_code,
                },
            )
            return BatchExecutionResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="FAILED",
                exit_code=exit_code,
                parent_release=parent_rel_id,
                release_id=None,
                pointer=parent_ptr,
                frozen_release=parent_frozen,
                gate=gate,
                reconciliation=reconciliation,
                reason_code=gate.primary_reason_code,
                check_id=gate.primary_check_id,
                quarantine_rel_path=q_art.evidence_rel_path,
                message=msg,
                repair_actions=repairs,
            )

        assert reconciliation is not None
        frozen = freeze_release(
            dataset_dir=ctx.dataset_dir,
            dataset_id=dataset_id,
            run_id=ctx.run_id,
            identity_hash=identity_doc["identity_hash"],
            transform_hash=ctx.transform_hash,
            parent_release=parent_rel_id,
            cutoff_utc=cutoff_utc,
            accepted_batches=candidate_batches,
            candidate_db=candidate_db,
            gate=gate,
            reconciliation=reconciliation,
            settings=settings,
            extra_evidence=extra_ev,
        )

        new_pointer = commit_release_pointer(
            dataset_dir=ctx.dataset_dir,
            dataset_id=dataset_id,
            frozen=frozen,
            expected_parent=parent_ptr,
            simulate_crash_before_replace=simulate_crash_before_replace,
        )

        if simulate_crash_after_replace:
            raise RuntimeError(
                f"Simulated post-commit crash after advancing pointer to '{frozen.release_id}' before terminal journal."
            )

        out_rows = int(reconciliation.totals.get("bookings_created", 0))
        journal.record_step(
            stage="commit",
            status="SUCCEEDED",
            release_id=frozen.release_id,
            input_rows=in_rows,
            duplicates=dup_rows,
            quarantined_rows=0,
            output_rows=out_rows,
            changed_keys=changed_keys_count,
            counts_by_feed=counts_by_feed,
            evidence={
                "checks_path": f"releases/{frozen.release_id}/evidence/checks.json",
                "reconciliation_path": f"releases/{frozen.release_id}/evidence/reconciliation.json",
                "business_digest": frozen.release_manifest["business_digest"],
                "generation": new_pointer.generation,
                "warnings": len(gate.warnings),
            },
        )
        return BatchExecutionResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="SUCCEEDED",
            exit_code=EXIT_OK,
            parent_release=parent_rel_id,
            release_id=frozen.release_id,
            pointer=new_pointer,
            frozen_release=frozen,
            gate=gate,
            reconciliation=reconciliation,
            reason_code=None,
            check_id=None,
            quarantine_rel_path=None,
            message=f"Published release '{frozen.release_id}' (generation {new_pointer.generation}).",
            repair_actions=repairs,
        )
    except (PointerCommitError, StaleGenerationError) as exc:
        return BatchExecutionResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="FAILED",
            exit_code=EXIT_TRANSIENT_OR_LOCK,
            parent_release=ctx.pinned_pointer.release_id if ctx.pinned_pointer else None,
            release_id=None,
            pointer=ctx.pinned_pointer,
            frozen_release=None,
            gate=None,
            reconciliation=None,
            reason_code="TRANSIENT_CONFLICT",
            check_id="T23",
            quarantine_rel_path=None,
            message=str(exc),
        )
    finally:
        lock.release()


def retry_sealed_batch(
    *,
    dataset_id: str,
    batch_id: str,
    settings: RuntimeSettings,
    renderer: RendererCallable | None,
    max_attempts: int = 3,
    backoff_seconds: tuple[float, ...] = (5.0, 20.0),
    transient_hook: Callable[[int], None] | None = None,
    mart_strategy: str = "p0_full",
) -> tuple[BatchExecutionResult, int]:
    """Retry a sealed batch from immutable stored raw input up to max_attempts for transient code 4 only.

    Never retries deterministic code 3 rejections. Returns (final_result, attempts_used).
    """
    dataset_dir = settings.dataset_dir(dataset_id)
    sealed = load_sealed_batch(dataset_dir, batch_id, verify=True)

    last_result: BatchExecutionResult | None = None
    attempts_used = 0
    for attempt in range(1, max_attempts + 1):
        attempts_used = attempt
        try:
            res = execute_sealed_batch(
                dataset_id=dataset_id,
                sealed_batch=sealed,
                settings=settings,
                renderer=renderer,
                operation="retry",
                mart_strategy=mart_strategy,
                transient_hook=transient_hook,
                attempt_number=attempt,
            )
        except PointerCommitError as exc:
            if not exc.transient or attempt >= max_attempts:
                raise
            delay = backoff_seconds[min(attempt - 1, len(backoff_seconds) - 1)] if backoff_seconds else 0.0
            time.sleep(delay)
            continue

        last_result = res
        if res.exit_code != EXIT_TRANSIENT_OR_LOCK:
            # Exit 0 (SUCCEEDED/NO_OP) or deterministic 2/3/5 -> stop immediately, no further retries!
            return res, attempts_used
        if attempt < max_attempts:
            delay = backoff_seconds[min(attempt - 1, len(backoff_seconds) - 1)] if backoff_seconds else 0.0
            time.sleep(delay)

    assert last_result is not None
    return last_result, attempts_used
