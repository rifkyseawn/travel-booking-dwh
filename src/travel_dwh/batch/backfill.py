"""Active release verification (including isolated full rebuild) and bounded historical backfill (T22)."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from travel_dwh.batch.context import (
    PinnedPointer,
    compute_transform_hash,
    create_run_context,
)
from travel_dwh.batch.dbt import (
    DbtInvocationResult,
    generate_run_profile,
    invoke_dbt,
    prepare_candidate_db,
)
from travel_dwh.batch.impact import ImpactPlan, compute_backfill_impact_plan
from travel_dwh.batch.journal import RunJournal
from travel_dwh.batch.lock import DatasetLock, WriterLockError
from travel_dwh.checks.parity import (
    ParityReport,
    compare_warehouses_parity,
    compute_business_digest,
)
from travel_dwh.checks.reconcile import ReconciliationReport, reconcile_candidate_against_raw
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    RuntimeSettings,
)
from travel_dwh.identity import SCHEMA_VERSION_V1
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.manifest import (
    ManifestError,
    SealedBatch,
    atomic_write_json,
    load_sealed_batch,
    read_dataset_identity,
)
from travel_dwh.publish.freeze import FrozenRelease, ReleaseIntegrityError
from travel_dwh.publish.gate import REQUIRED_CANDIDATE_CHECK_GROUPS
from travel_dwh.publish.pointer import resolve_active_release
from travel_dwh.publish.recovery import reconcile_interrupted_runs


@dataclass
class VerifyResult:
    """Structured outcome of `travel-dwh verify [--compare-full]`."""

    dataset_id: str
    ok: bool
    exit_code: int
    reason_code: str | None
    message: str
    pointer: PinnedPointer | None = None
    release_id: str | None = None
    cutoff_utc: str | None = None
    accepted_batches: tuple[str, ...] = ()
    business_digest: str | None = None
    compare_full: bool = False
    reconciliation: ReconciliationReport | None = None
    parity: ParityReport | None = None
    run_id: str | None = None
    evidence_rel_path: str | None = None
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_id": self.dataset_id,
            "ok": self.ok,
            "exit_code": self.exit_code,
            "reason_code": self.reason_code,
            "message": self.message,
            "release_id": self.release_id,
            "generation": self.pointer.generation if self.pointer else None,
            "cutoff_utc": self.cutoff_utc,
            "accepted_batches": list(self.accepted_batches),
            "business_digest": self.business_digest,
            "compare_full": self.compare_full,
            "reconciliation_ok": self.reconciliation.ok if self.reconciliation else None,
            "totals": self.reconciliation.totals if self.reconciliation else None,
            "parity_ok": self.parity.ok if self.parity else None,
            "parity_mode": self.parity.mode if self.parity else None,
            "parity_diffs": [asdict(d) for d in self.parity.diffs] if self.parity else [],
            "run_id": self.run_id,
            "evidence_path": self.evidence_rel_path,
            "errors": list(self.errors),
        }


@dataclass
class BackfillResult:
    """Structured outcome of `travel-dwh backfill --from YYYY-MM-DD --to YYYY-MM-DD`."""

    run_id: str
    dataset_id: str
    from_date: str
    to_date: str
    status: str  # NO_OP | FAILED
    exit_code: int
    reason_code: str | None
    message: str
    pointer: PinnedPointer | None = None
    release_id: str | None = None
    cutoff_utc: str | None = None
    business_digest: str | None = None
    impacted_keys: dict[str, int] = field(default_factory=dict)
    outside_window_dependencies: dict[str, list[str]] = field(default_factory=dict)
    reconciliation: ReconciliationReport | None = None
    parity: ParityReport | None = None
    evidence_rel_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dataset_id": self.dataset_id,
            "from_date": self.from_date,
            "to_date": self.to_date,
            "status": self.status,
            "exit_code": self.exit_code,
            "reason_code": self.reason_code,
            "message": self.message,
            "release_id": self.release_id,
            "generation": self.pointer.generation if self.pointer else None,
            "cutoff_utc": self.cutoff_utc,
            "business_digest": self.business_digest,
            "impacted_keys": dict(self.impacted_keys),
            "outside_window_dependencies": dict(self.outside_window_dependencies),
            "reconciliation_ok": self.reconciliation.ok if self.reconciliation else None,
            "parity_ok": self.parity.ok if self.parity else None,
            "parity_diffs": [asdict(d) for d in self.parity.diffs] if self.parity else [],
            "evidence_path": self.evidence_rel_path,
        }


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


def _load_accepted_sealed_batches(
    dataset_dir: Path,
    frozen: FrozenRelease,
) -> list[SealedBatch]:
    """Load strictly the accepted sealed batches pinned in release.json (excluding rejected batches)."""
    accepted_sealed: list[SealedBatch] = []
    for pair in frozen.release_manifest["accepted"]:
        bid = str(pair["batch_id"])
        expected_hash = str(pair["manifest_hash"])
        sb = load_sealed_batch(dataset_dir, bid, verify=True)
        if sb.batch_manifest_sha256 != expected_hash:
            raise ReleaseIntegrityError(
                f"Accepted batch '{bid}' manifest digest mismatch: "
                f"release={expected_hash}, disk={sb.batch_manifest_sha256}."
            )
        accepted_sealed.append(sb)
    return accepted_sealed


def _verify_release_gates_evidence(frozen: FrozenRelease) -> list[str]:
    errors: list[str] = []
    checks_summary = frozen.release_manifest.get("checks", {})
    if not checks_summary.get("passed"):
        errors.append("release.json checks.passed is not True.")

    checks_file = frozen.release_dir / "evidence" / "checks.json"
    if not checks_file.is_file():
        errors.append("Missing release evidence/checks.json.")
        return errors

    try:
        doc = json.loads(checks_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        errors.append(f"Corrupt evidence/checks.json: {exc}")
        return errors

    if not doc.get("passed"):
        errors.append("evidence/checks.json passed is not True.")

    by_id = {str(r["check_id"]): r for r in doc.get("checks", []) if isinstance(r, dict)}
    for req_id in REQUIRED_CANDIDATE_CHECK_GROUPS:
        rec = by_id.get(req_id)
        if rec is None:
            errors.append(f"Missing required gate check '{req_id}' in evidence/checks.json.")
            continue
        status = rec.get("status")
        if status == "PASS":
            continue
        if status == "WARN" and req_id.startswith("T25") and rec.get("reason_code") == "FEED_LATE":
            continue
        errors.append(f"Required gate check '{req_id}' has non-passing status '{status}'.")
    return errors


def _parse_iso_date(text: str, label: str) -> dt.date:
    try:
        parsed = dt.date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"Invalid {label} date {text!r}; expected YYYY-MM-DD.") from exc
    if parsed.isoformat() != text:
        raise ValueError(f"Non-canonical {label} date {text!r}; expected YYYY-MM-DD.")
    return parsed


def verify_active_release(
    *,
    dataset_id: str,
    settings: RuntimeSettings,
    compare_full: bool = False,
    mart_strategy: str = "p0_full",
) -> VerifyResult:
    """Validate pinned active release integrity, gates, raw oracle, and optional isolated full rebuild.

    Never repoints current.json and never mutates the active release.
    """
    ctx = create_run_context(dataset_id=dataset_id, operation="verify", settings=settings)
    dataset_dir = ctx.dataset_dir
    if not dataset_dir.is_dir():
        return VerifyResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            reason_code="DATASET_NOT_FOUND",
            message=f"Dataset '{dataset_id}' does not exist under '{settings.data_root}'.",
            compare_full=compare_full,
        )

    try:
        identity_doc = read_dataset_identity(dataset_dir)
        active = resolve_active_release(dataset_dir)
    except (ManifestError, ReleaseIntegrityError) as exc:
        return VerifyResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            reason_code="RELEASE_INTEGRITY_ERROR",
            message=str(exc),
            compare_full=compare_full,
            errors=[str(exc)],
        )

    if active is None:
        return VerifyResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            reason_code="NO_ACTIVE_RELEASE",
            message=f"Dataset '{dataset_id}' has no committed active release.",
            compare_full=compare_full,
        )

    pointer, frozen = active
    errors: list[str] = []
    if frozen.release_manifest["identity_hash"] != identity_doc["identity_hash"]:
        errors.append(
            f"Release identity_hash {frozen.release_manifest['identity_hash']} does not match "
            f"dataset identity.json {identity_doc['identity_hash']}."
        )
    errors.extend(_verify_release_gates_evidence(frozen))

    active_db = frozen.release_dir / "warehouse.duckdb"
    live_digest = compute_business_digest(active_db, settings)
    expected_digest = str(frozen.release_manifest["business_digest"])
    if live_digest.business_digest != expected_digest:
        errors.append(
            f"Live business_digest {live_digest.business_digest} differs from release.json {expected_digest}."
        )

    try:
        accepted_sealed = _load_accepted_sealed_batches(dataset_dir, frozen)
    except (ManifestError, ReleaseIntegrityError) as exc:
        return VerifyResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            reason_code="ACCEPTED_MANIFEST_INVALID",
            message=str(exc),
            pointer=pointer,
            release_id=frozen.release_id,
            cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
            business_digest=live_digest.business_digest,
            compare_full=compare_full,
            errors=[*errors, str(exc)],
        )

    accepted_ids = tuple(b.batch_id for b in accepted_sealed)
    reconciliation, _ = reconcile_candidate_against_raw(
        candidate_db=active_db,
        sealed_batches=accepted_sealed,
        settings=settings,
    )
    if not reconciliation.ok:
        errors.append(
            f"Independent raw reconciliation failed: {len(reconciliation.oracle_findings)} oracle finding(s), "
            f"{len(reconciliation.discrepancies)} discrepancy(ies)."
        )

    if errors:
        return VerifyResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            reason_code="VERIFY_FAILED",
            message="; ".join(errors),
            pointer=pointer,
            release_id=frozen.release_id,
            cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
            accepted_batches=accepted_ids,
            business_digest=live_digest.business_digest,
            compare_full=compare_full,
            reconciliation=reconciliation,
            errors=errors,
        )

    parity: ParityReport | None = None
    evidence_rel: str | None = None
    run_id_used: str | None = None

    if compare_full:
        run_id_used = ctx.run_id
        current_transform_hash = compute_transform_hash(settings.repo_root)
        release_transform_hash = str(frozen.release_manifest["transform_hash"])
        if release_transform_hash != current_transform_hash:
            msg = (
                f"Transform hash mismatch for full rebuild comparison: active release has "
                f"{release_transform_hash}, current code has {current_transform_hash}."
            )
            return VerifyResult(
                dataset_id=dataset_id,
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="TRANSFORM_INCOMPATIBLE",
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
                accepted_batches=accepted_ids,
                business_digest=live_digest.business_digest,
                compare_full=True,
                reconciliation=reconciliation,
                run_id=run_id_used,
                errors=[msg],
            )

        admission = classify_sealed_batches(accepted_sealed, settings)
        if not admission.ok:
            msg = f"Accepted batch set failed clean classification during --compare-full ({len(admission.issues)} issues)."
            return VerifyResult(
                dataset_id=dataset_id,
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="COMPARE_FULL_ADMISSION_FAILED",
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
                accepted_batches=accepted_ids,
                business_digest=live_digest.business_digest,
                compare_full=True,
                reconciliation=reconciliation,
                run_id=run_id_used,
                errors=[msg],
            )

        scratch_db, _ = prepare_candidate_db(
            run_dir=ctx.run_dir,
            sealed_batches=accepted_sealed,
            dispositions=admission.dispositions,
            settings=settings,
            parent_release_db=None,
            impact_rows=(),
        )
        profiles_path = generate_run_profile(
            run_dir=ctx.run_dir, candidate_db=scratch_db, settings=settings
        )
        cal_start, cal_end = _calendar_bounds(accepted_sealed)
        dbt_vars = {
            "cutoff_utc": str(frozen.release_manifest["cutoff_utc"]),
            "dataset_mode": identity_doc["mode"],
            "incremental_mode": False,
            "mart_strategy": mart_strategy,
            "calendar_start": cal_start,
            "calendar_end": cal_end,
        }
        parse_res = invoke_dbt(
            subcommand=["parse"],
            invocation_name="01_parse",
            run_dir=ctx.run_dir,
            profiles_dir=profiles_path.parent,
            settings=settings,
            dbt_vars=dbt_vars,
        )
        build_res: DbtInvocationResult | None = None
        if parse_res.returncode == 0:
            build_res = invoke_dbt(
                subcommand=["build"],
                invocation_name="02_build",
                run_dir=ctx.run_dir,
                profiles_dir=profiles_path.parent,
                settings=settings,
                dbt_vars=dbt_vars,
                full_refresh=True,
            )
        if parse_res.returncode != 0 or build_res is None or build_res.returncode != 0:
            msg = "Isolated --compare-full dbt build failed."
            return VerifyResult(
                dataset_id=dataset_id,
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="COMPARE_FULL_BUILD_FAILED",
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
                accepted_batches=accepted_ids,
                business_digest=live_digest.business_digest,
                compare_full=True,
                reconciliation=reconciliation,
                run_id=run_id_used,
                errors=[msg],
            )

        parity = compare_warehouses_parity(
            left_db=active_db,
            right_db=scratch_db,
            settings=settings,
        )
        evidence_rel = f"runs/{ctx.run_id}/evidence/verify_parity.json"
        atomic_write_json(
            dataset_dir / evidence_rel,
            {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": ctx.run_id,
                "dataset_id": dataset_id,
                "release_id": frozen.release_id,
                "accepted_batches": list(accepted_ids),
                "parity_ok": parity.ok,
                "mode": parity.mode,
                "left_digest": parity.left_digest,
                "right_digest": parity.right_digest,
                "diffs": [asdict(d) for d in parity.diffs],
            },
        )
        if not parity.ok:
            msg = (
                f"Full rebuild parity mismatch against active release '{frozen.release_id}': "
                f"{len(parity.diffs)} relation(s) differed."
            )
            return VerifyResult(
                dataset_id=dataset_id,
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="PARITY_MISMATCH",
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
                accepted_batches=accepted_ids,
                business_digest=live_digest.business_digest,
                compare_full=True,
                reconciliation=reconciliation,
                parity=parity,
                run_id=run_id_used,
                evidence_rel_path=evidence_rel,
                errors=[msg],
            )

    return VerifyResult(
        dataset_id=dataset_id,
        ok=True,
        exit_code=EXIT_OK,
        reason_code=None,
        message=(
            f"Verified release '{frozen.release_id}' (generation {pointer.generation}, "
            f"accepted={list(accepted_ids)}, compare_full={compare_full})."
        ),
        pointer=pointer,
        release_id=frozen.release_id,
        cutoff_utc=str(frozen.release_manifest["cutoff_utc"]),
        accepted_batches=accepted_ids,
        business_digest=live_digest.business_digest,
        compare_full=compare_full,
        reconciliation=reconciliation,
        parity=parity,
        run_id=run_id_used,
        evidence_rel_path=evidence_rel,
    )


def _identify_outside_window_dependencies(
    plan: ImpactPlan,
    from_date: dt.date,
    to_date: dt.date,
) -> dict[str, list[str]]:
    """Summarize impacted day partitions that fell outside [from_date, to_date] via transitive expansion."""
    start_s = from_date.isoformat()
    end_s = to_date.isoformat()
    outside: dict[str, list[str]] = {}
    for label, days in (
        ("cohort_days", plan.impacted_cohort_days),
        ("cashflow_days", plan.impacted_cashflow_days),
        ("payment_days", plan.impacted_payment_days),
        ("flight_days", plan.impacted_flight_days),
    ):
        ext = sorted(d for d in days if d < start_s or d > end_s)
        if ext:
            outside[label] = ext
    return outside


def run_backfill(
    *,
    dataset_id: str,
    from_date_str: str,
    to_date_str: str,
    settings: RuntimeSettings,
    mart_strategy: str = "p0_full",
    corrupt_candidate_hook: Callable[[Path], None] | None = None,
) -> BackfillResult:
    """Recompute affected history for inclusive UTC [from_date, to_date] against active cutoff and verify T22 parity.

    A backfill is never a new intake. When T22 parity and business_digest match active release,
    records verified NO_OP and preserves pointer, active release, and cutoff unchanged.
    """
    ctx = create_run_context(dataset_id=dataset_id, operation="backfill", settings=settings)

    try:
        from_date = _parse_iso_date(from_date_str, "--from")
        to_date = _parse_iso_date(to_date_str, "--to")
        if from_date > to_date:
            raise ValueError(
                f"Invalid backfill range: --from ({from_date_str}) cannot be after --to ({to_date_str})."
            )
    except ValueError as exc:
        return BackfillResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            from_date=from_date_str,
            to_date=to_date_str,
            status="FAILED",
            exit_code=EXIT_USAGE_OR_CONFIG,
            reason_code="INVALID_DATE_RANGE",
            message=str(exc),
        )

    if not ctx.dataset_dir.is_dir():
        return BackfillResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            from_date=from_date_str,
            to_date=to_date_str,
            status="FAILED",
            exit_code=EXIT_USAGE_OR_CONFIG,
            reason_code="DATASET_NOT_FOUND",
            message=f"Dataset '{dataset_id}' does not exist under '{settings.data_root}'.",
        )

    try:
        lock = DatasetLock(ctx.dataset_dir, run_id=ctx.run_id, operation="backfill")
        lock.acquire()
    except WriterLockError as exc:
        return BackfillResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            from_date=from_date_str,
            to_date=to_date_str,
            status="FAILED",
            exit_code=EXIT_TRANSIENT_OR_LOCK,
            reason_code="WRITER_LOCKED",
            message=str(exc),
        )

    try:
        reconcile_interrupted_runs(ctx.dataset_dir, settings, dataset_id=dataset_id)
        try:
            identity_doc = read_dataset_identity(ctx.dataset_dir)
            active = resolve_active_release(ctx.dataset_dir)
        except (ManifestError, ReleaseIntegrityError) as exc:
            return BackfillResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                from_date=from_date_str,
                to_date=to_date_str,
                status="FAILED",
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="RELEASE_INTEGRITY_ERROR",
                message=str(exc),
            )

        if active is None:
            return BackfillResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                from_date=from_date_str,
                to_date=to_date_str,
                status="FAILED",
                exit_code=EXIT_USAGE_OR_CONFIG,
                reason_code="NO_ACTIVE_RELEASE",
                message=f"Dataset '{dataset_id}' has no active release to backfill.",
            )

        pointer, frozen = active
        active_cutoff = str(frozen.release_manifest["cutoff_utc"])
        active_digest = str(frozen.release_manifest["business_digest"])
        active_db = frozen.release_dir / "warehouse.duckdb"

        journal = RunJournal(
            dataset_dir=ctx.dataset_dir,
            dataset_id=dataset_id,
            run_id=ctx.run_id,
            operation="backfill",
            git_revision=ctx.git_revision,
            parameters={
                "from_date": from_date_str,
                "to_date": to_date_str,
                "mart_strategy": mart_strategy,
                "settings": settings.to_sanitized_dict(),
            },
            parent_release=frozen.release_id,
            data_cutoff_utc=active_cutoff,
        )
        journal.record_step(stage="plan", status="STARTED")

        if str(frozen.release_manifest["transform_hash"]) != ctx.transform_hash:
            msg = (
                f"Incompatible transform_hash for backfill: active release has "
                f"{frozen.release_manifest['transform_hash']}, current code has {ctx.transform_hash}. "
                "Use an isolated full rebuild / migration."
            )
            journal.record_step(
                stage="plan",
                status="FAILED",
                reason_code="TRANSFORM_INCOMPATIBLE",
                error_summary=msg,
            )
            return BackfillResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                from_date=from_date_str,
                to_date=to_date_str,
                status="FAILED",
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="TRANSFORM_INCOMPATIBLE",
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=active_cutoff,
                business_digest=active_digest,
            )

        try:
            accepted_sealed = _load_accepted_sealed_batches(ctx.dataset_dir, frozen)
        except (ManifestError, ReleaseIntegrityError) as exc:
            journal.record_step(
                stage="plan",
                status="FAILED",
                reason_code="ACCEPTED_MANIFEST_INVALID",
                error_summary=str(exc),
            )
            return BackfillResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                from_date=from_date_str,
                to_date=to_date_str,
                status="FAILED",
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code="ACCEPTED_MANIFEST_INVALID",
                message=str(exc),
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=active_cutoff,
                business_digest=active_digest,
            )

        admission = classify_sealed_batches(accepted_sealed, settings)
        impact_plan = compute_backfill_impact_plan(
            run_id=ctx.run_id,
            parent_db=active_db,
            admission=admission,
            from_date=from_date,
            to_date=to_date,
        )
        impacted_summary = {
            "flights": len(impact_plan.impacted_flights),
            "bookings": len(impact_plan.impacted_bookings),
            "payments": len(impact_plan.impacted_payments),
            "refunds": len(impact_plan.impacted_refunds),
            "booking_events": len(impact_plan.impacted_events),
        }
        outside_deps = _identify_outside_window_dependencies(impact_plan, from_date, to_date)

        journal.record_step(
            stage="build",
            status="RUNNING",
            changed_keys=impact_plan.total_changed_keys,
            evidence={
                "impacted_keys": impacted_summary,
                "outside_window_dependencies": outside_deps,
            },
        )

        # Build candidate incrementally from closed parent DB copy without appending any new batch rows!
        candidate_db, _ = prepare_candidate_db(
            run_dir=ctx.run_dir,
            sealed_batches=accepted_sealed,
            dispositions=admission.dispositions,
            settings=settings,
            parent_release_db=active_db,
            append_batches_only=[],
            impact_rows=impact_plan.rows,
        )
        profiles_path = generate_run_profile(
            run_dir=ctx.run_dir, candidate_db=candidate_db, settings=settings
        )
        cal_start, cal_end = _calendar_bounds(accepted_sealed)
        dbt_vars = {
            "cutoff_utc": active_cutoff,
            "dataset_mode": identity_doc["mode"],
            "incremental_mode": True,
            "mart_strategy": mart_strategy,
            "calendar_start": cal_start,
            "calendar_end": cal_end,
        }
        parse_res = invoke_dbt(
            subcommand=["parse"],
            invocation_name="01_parse",
            run_dir=ctx.run_dir,
            profiles_dir=profiles_path.parent,
            settings=settings,
            dbt_vars=dbt_vars,
        )
        build_res: DbtInvocationResult | None = None
        if parse_res.returncode == 0:
            build_res = invoke_dbt(
                subcommand=["build"],
                invocation_name="02_build",
                run_dir=ctx.run_dir,
                profiles_dir=profiles_path.parent,
                settings=settings,
                dbt_vars=dbt_vars,
                full_refresh=False,
            )

        if parse_res.returncode != 0 or build_res is None or build_res.returncode != 0:
            msg = "Backfill candidate dbt build failed; active pointer preserved."
            journal.record_step(
                stage="build",
                status="FAILED",
                changed_keys=impact_plan.total_changed_keys,
                reason_code="DBT_BUILD_FAILED",
                error_summary=msg,
            )
            return BackfillResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                from_date=from_date_str,
                to_date=to_date_str,
                status="FAILED",
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                reason_code="DBT_BUILD_FAILED",
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=active_cutoff,
                business_digest=active_digest,
                impacted_keys=impacted_summary,
                outside_window_dependencies=outside_deps,
            )

        if corrupt_candidate_hook is not None:
            corrupt_candidate_hook(candidate_db)

        reconciliation, _ = reconcile_candidate_against_raw(
            candidate_db=candidate_db,
            sealed_batches=accepted_sealed,
            settings=settings,
        )
        parity = compare_warehouses_parity(
            left_db=active_db,
            right_db=candidate_db,
            settings=settings,
        )

        evidence_rel = f"runs/{ctx.run_id}/evidence/backfill_parity.json"
        atomic_write_json(
            ctx.dataset_dir / evidence_rel,
            {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": ctx.run_id,
                "dataset_id": dataset_id,
                "from_date": from_date_str,
                "to_date": to_date_str,
                "active_release": frozen.release_id,
                "cutoff_utc": active_cutoff,
                "impacted_keys": impacted_summary,
                "outside_window_dependencies": outside_deps,
                "reconciliation_ok": reconciliation.ok,
                "parity_ok": parity.ok,
                "parity_mode": parity.mode,
                "active_digest": parity.left_digest,
                "candidate_digest": parity.right_digest,
                "diffs": [asdict(d) for d in parity.diffs],
            },
        )

        if not reconciliation.ok or not parity.ok or parity.right_digest != active_digest:
            reason = "PARITY_MISMATCH" if not parity.ok else "TOTAL_MISMATCH"
            msg = (
                f"Backfill candidate differed from active release '{frozen.release_id}' "
                f"(reconciliation_ok={reconciliation.ok}, parity_ok={parity.ok}, "
                f"diffs={len(parity.diffs)}); active pointer preserved."
            )
            journal.record_step(
                stage="parity",
                status="FAILED",
                changed_keys=impact_plan.total_changed_keys,
                reason_code=reason,
                error_summary=msg,
                evidence={
                    "backfill_parity_path": evidence_rel,
                    "diff_count": len(parity.diffs),
                },
            )
            return BackfillResult(
                run_id=ctx.run_id,
                dataset_id=dataset_id,
                from_date=from_date_str,
                to_date=to_date_str,
                status="FAILED",
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                reason_code=reason,
                message=msg,
                pointer=pointer,
                release_id=frozen.release_id,
                cutoff_utc=active_cutoff,
                business_digest=active_digest,
                impacted_keys=impacted_summary,
                outside_window_dependencies=outside_deps,
                reconciliation=reconciliation,
                parity=parity,
                evidence_rel_path=evidence_rel,
            )

        # Equivalent business digest and zero T22 parity diffs -> verified NO_OP preserving pointer!
        msg = (
            f"Backfill {from_date_str}..{to_date_str} verified exact T22 parity across all 19 business "
            f"relations; recorded NO_OP preserving release '{frozen.release_id}' (generation {pointer.generation})."
        )
        journal.record_step(
            stage="parity",
            status="NO_OP",
            release_id=frozen.release_id,
            changed_keys=impact_plan.total_changed_keys,
            output_rows=int(reconciliation.totals.get("bookings_created", 0)),
            evidence={
                "backfill_parity_path": evidence_rel,
                "business_digest": active_digest,
                "generation": pointer.generation,
                "outside_window_dependencies": outside_deps,
            },
        )
        return BackfillResult(
            run_id=ctx.run_id,
            dataset_id=dataset_id,
            from_date=from_date_str,
            to_date=to_date_str,
            status="NO_OP",
            exit_code=EXIT_OK,
            reason_code=None,
            message=msg,
            pointer=pointer,
            release_id=frozen.release_id,
            cutoff_utc=active_cutoff,
            business_digest=active_digest,
            impacted_keys=impacted_summary,
            outside_window_dependencies=outside_deps,
            reconciliation=reconciliation,
            parity=parity,
            evidence_rel_path=evidence_rel,
        )
    finally:
        lock.release()
