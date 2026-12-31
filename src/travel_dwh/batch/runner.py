"""High-level runners for `travel-dwh run` (golden/practice/synthetic) and safe repeating `travel-dwh demo`."""

from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from travel_dwh.batch.retry import BatchExecutionResult, execute_sealed_batch
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_USAGE_OR_CONFIG,
    ConfigError,
    RuntimeSettings,
    resolve_settings,
    validate_dataset_id,
)
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import (
    ManifestError,
    SealingConflictError,
    build_identity_document,
    compute_golden_base_digest,
    read_dataset_identity,
)
from travel_dwh.publish.freeze import ReleaseIntegrityError
from travel_dwh.publish.pointer import resolve_active_release
from travel_dwh.publish.recovery import reconcile_interrupted_runs
from travel_dwh.report.export import ReportResult, rebuild_dataset_report
from travel_dwh.report.render import render_candidate_dashboard
from travel_dwh.sources.synthetic import (
    GENERATOR_VERSION,
    generate_commercial_deliveries,
    load_staged_delivery_bundle,
    resolve_sim_parameters,
)

GOLDEN_BATCH_IDS = ("A", "B", "C", "C2")
SYNTHETIC_CUTOFF_MAP: dict[str, tuple[str, ...]] = {
    "2025-02-02": ("A",),
    "2025-02-03": ("A", "B"),
}


@dataclass
class MultiStepRunResult:
    """Orchestration summary for golden demo or multi-batch synthetic/BTS runs."""

    operation: str
    dataset_id: str
    mode: str
    ok: bool
    exit_code: int
    message: str
    active_release_id: str | None = None
    active_generation: int | None = None
    business_digest: str | None = None
    step_results: list[dict[str, Any]] = field(default_factory=list)
    report: ReportResult | None = None
    repeat_demo_verified: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation": self.operation,
            "dataset_id": self.dataset_id,
            "mode": self.mode,
            "ok": self.ok,
            "exit_code": self.exit_code,
            "message": self.message,
            "active_release_id": self.active_release_id,
            "active_generation": self.active_generation,
            "business_digest": self.business_digest,
            "repeat_demo_verified": self.repeat_demo_verified,
            "steps": self.step_results,
            "report": self.report.to_dict() if self.report else None,
        }


def _summarize_step(res: BatchExecutionResult) -> dict[str, Any]:
    return {
        "run_id": res.run_id,
        "batch_id": res.batch_id,
        "status": res.status,
        "exit_code": res.exit_code,
        "release_id": res.release_id,
        "generation": res.pointer.generation if res.pointer else None,
        "reason_code": res.reason_code,
        "check_id": res.check_id,
        "quarantine_path": res.quarantine_rel_path,
        "totals": res.reconciliation.totals if res.reconciliation else None,
        "message": res.message,
    }


def _baseline_golden_dir(settings: RuntimeSettings) -> Path:
    return (settings.repo_root / "tests" / "fixtures" / "golden").resolve()


def run_golden_batch(
    *,
    dataset_id: str,
    batch_id: str,
    settings: RuntimeSettings,
    fixture_root: Path | None = None,
    output_path: Path | None = None,
    mart_strategy: str = "p0_full",
) -> MultiStepRunResult:
    """Execute one explicit golden (or isolated practice --fixture-root) batch delivery."""
    valid_ds = validate_dataset_id(dataset_id)
    if batch_id not in GOLDEN_BATCH_IDS:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="golden",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message=f"Unsupported golden batch '{batch_id}'. Allowed: {', '.join(GOLDEN_BATCH_IDS)}.",
        )

    baseline_dir = _baseline_golden_dir(settings)
    if fixture_root is not None:
        resolved_fx = fixture_root.resolve()
        if valid_ds == "golden":
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="golden",
                ok=False,
                exit_code=EXIT_USAGE_OR_CONFIG,
                message="Practice --fixture-root cannot target the reserved baseline dataset 'golden'. Use a separate dataset ID (e.g. latihan15).",
            )
        if resolved_fx == baseline_dir:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="golden",
                ok=False,
                exit_code=EXIT_USAGE_OR_CONFIG,
                message="Practice --fixture-root must point to a modified copy, not the original tests/fixtures/golden directory.",
            )
        if not resolved_fx.is_dir():
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="golden",
                ok=False,
                exit_code=EXIT_USAGE_OR_CONFIG,
                message=f"Fixture root directory not found: '{fixture_root}'.",
            )
        source_dir = resolved_fx
    else:
        source_dir = baseline_dir

    dataset_dir = settings.dataset_dir(valid_ds)
    try:
        base_digest = compute_golden_base_digest(source_dir)
        identity = build_identity_document(
            dataset_id=valid_ds,
            mode="golden",
            base_digest=base_digest,
            generator_version=None,
            seed=None,
            preset=None,
            business_parameters={"calendar": "2025-01"},
        )
        delivery = load_golden_batch_delivery(source_dir, batch_id)
        sealed = seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=delivery,
            settings=settings,
        )
    except (SealingConflictError, ManifestError) as exc:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="golden",
            ok=False,
            exit_code=EXIT_CONTRACT_OR_BUSINESS,
            message=str(exc),
        )

    res = execute_sealed_batch(
        dataset_id=valid_ds,
        sealed_batch=sealed,
        settings=settings,
        renderer=render_candidate_dashboard,
        operation="run",
        mart_strategy=mart_strategy,
    )

    rep: ReportResult | None = None
    active = resolve_active_release(dataset_dir)
    if active is not None:
        rep = rebuild_dataset_report(
            dataset_id=valid_ds,
            settings=settings,
            output_path=output_path,
            allow_public_golden_export=(valid_ds == "golden" and fixture_root is None),
        )
        if res.exit_code == EXIT_OK and not rep.ok:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="golden",
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                message=rep.message,
                active_release_id=active[0].release_id,
                active_generation=active[0].generation,
                business_digest=str(active[1].release_manifest["business_digest"]),
                step_results=[_summarize_step(res)],
                report=rep,
            )

    return MultiStepRunResult(
        operation="run",
        dataset_id=valid_ds,
        mode="golden",
        ok=(res.exit_code == EXIT_OK),
        exit_code=res.exit_code,
        message=res.message,
        active_release_id=active[0].release_id if active else None,
        active_generation=active[0].generation if active else None,
        business_digest=str(active[1].release_manifest["business_digest"]) if active else None,
        step_results=[_summarize_step(res)],
        report=rep,
    )


def run_synthetic_sequence(
    *,
    dataset_id: str,
    preset: str,
    seed: int,
    settings: RuntimeSettings,
    as_of: str | None = None,
    output_path: Path | None = None,
    mart_strategy: str = "p0_full",
) -> MultiStepRunResult:
    """Generate (or reuse pending B) fixed sim-v2 A/B deliveries, ingest sequentially, and export dataset report."""
    valid_ds = validate_dataset_id(dataset_id)
    if valid_ds == "golden":
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="synthetic",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message="Dataset ID 'golden' is reserved for golden mode. Choose a distinct dataset ID (e.g. syn42).",
        )

    target_as_of = as_of if as_of is not None else "2025-02-03"
    if target_as_of not in SYNTHETIC_CUTOFF_MAP:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="synthetic",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message=f"Unsupported --as-of '{target_as_of}'. Declared UTC cutoffs: {sorted(SYNTHETIC_CUTOFF_MAP.keys())}.",
        )
    target_batches = SYNTHETIC_CUTOFF_MAP[target_as_of]
    target_cutoff_iso = f"{target_as_of}T00:00:00.000000Z"

    try:
        params = resolve_sim_parameters(preset=preset, seed=seed, repo_root=settings.repo_root)
    except ConfigError as exc:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="synthetic",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message=str(exc),
        )

    from travel_dwh.sources.synthetic import compute_synthetic_base_digest

    base_digest = compute_synthetic_base_digest(params)
    identity = build_identity_document(
        dataset_id=valid_ds,
        mode="synthetic",
        base_digest=base_digest,
        generator_version=GENERATOR_VERSION,
        seed=seed,
        preset=preset,
        business_parameters=params.business_parameters_dict(),
    )

    dataset_dir = settings.dataset_dir(valid_ds)
    # Verify stored identity & horizon BEFORE any generation (docs/runbook.md)!
    if (dataset_dir / "identity.json").is_file():
        existing_id = read_dataset_identity(dataset_dir)
        if existing_id["identity_hash"] != identity["identity_hash"]:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="synthetic",
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                message=(
                    f"Dataset '{valid_ds}' already belongs to identity {existing_id['identity_hash'][:12]}...; "
                    "cannot overwrite with different preset/seed."
                ),
            )

    active_before = resolve_active_release(dataset_dir)
    if active_before is not None:
        cur_cutoff = str(active_before[1].release_manifest["cutoff_utc"])
        if cur_cutoff > target_cutoff_iso:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="synthetic",
                ok=False,
                exit_code=EXIT_USAGE_OR_CONFIG,
                message=(
                    f"Dataset '{valid_ds}' is already at cutoff {cur_cutoff}, later than requested --as-of "
                    f"{target_as_of}. No silent rollback; use 'verify' or a separate workspace."
                ),
            )

    staged_dir = dataset_dir / "staged_deliveries"
    if (staged_dir / "generation_summary.json").is_file():
        bundle = load_staged_delivery_bundle(bundle_dir=staged_dir)
        if bundle.base_digest != base_digest or bundle.seed != seed or bundle.preset_name != preset:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="synthetic",
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                message=f"Existing staged delivery bundle under '{valid_ds}' does not match requested identity.",
            )
    else:
        from travel_dwh.sources.preflight import check_scale_preflight

        pf = check_scale_preflight(
            preset=preset,
            booking_target=params.booking_target,
            flight_count=params.synthetic_legs,
            target_dir=dataset_dir,
            settings=settings,
        )
        if not pf.ok:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="synthetic",
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                message=pf.error_message or "Insufficient disk space for requested preset.",
            )
        bundle = generate_commercial_deliveries(
            params=params,
            output_dir=staged_dir,
            settings=settings,
            mode="synthetic",
        )

    delivery_by_id = {"A": bundle.batch_a_delivery, "B": bundle.batch_b_delivery}
    steps: list[dict[str, Any]] = []
    for bid in target_batches:
        sealed = seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=delivery_by_id[bid],
            settings=settings,
        )
        res = execute_sealed_batch(
            dataset_id=valid_ds,
            sealed_batch=sealed,
            settings=settings,
            renderer=render_candidate_dashboard,
            operation="run",
            mart_strategy=mart_strategy,
        )
        steps.append(_summarize_step(res))
        if res.exit_code != EXIT_OK:
            active_now = resolve_active_release(dataset_dir)
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="synthetic",
                ok=False,
                exit_code=res.exit_code,
                message=res.message,
                active_release_id=active_now[0].release_id if active_now else None,
                active_generation=active_now[0].generation if active_now else None,
                business_digest=str(active_now[1].release_manifest["business_digest"]) if active_now else None,
                step_results=steps,
            )

    active_after = resolve_active_release(dataset_dir)
    assert active_after is not None
    rep = rebuild_dataset_report(
        dataset_id=valid_ds,
        settings=settings,
        output_path=output_path,
        allow_public_golden_export=False,
    )
    if not rep.ok:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="synthetic",
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            message=rep.message,
            active_release_id=active_after[0].release_id,
            active_generation=active_after[0].generation,
            business_digest=str(active_after[1].release_manifest["business_digest"]),
            step_results=steps,
            report=rep,
        )

    return MultiStepRunResult(
        operation="run",
        dataset_id=valid_ds,
        mode="synthetic",
        ok=True,
        exit_code=EXIT_OK,
        message=(
            f"Completed synthetic preset={preset} seed={seed} through {target_batches[-1]} "
            f"(active release '{active_after[0].release_id}', generation {active_after[0].generation})."
        ),
        active_release_id=active_after[0].release_id,
        active_generation=active_after[0].generation,
        business_digest=str(active_after[1].release_manifest["business_digest"]),
        step_results=steps,
        report=rep,
    )


def _execute_golden_sequence_into_root(
    *,
    settings: RuntimeSettings,
    dataset_id: str = "golden",
) -> tuple[bool, int, str, list[dict[str, Any]], str | None]:
    """Execute A -> B -> replay B -> expected rejected C cleanly inside settings.data_root."""
    golden_dir = _baseline_golden_dir(settings)
    dataset_dir = settings.dataset_dir(dataset_id)
    reconcile_interrupted_runs(dataset_dir, settings, dataset_id=dataset_id)

    identity = build_identity_document(
        dataset_id=dataset_id,
        mode="golden",
        base_digest=compute_golden_base_digest(golden_dir),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed = {
        bid: seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=load_golden_batch_delivery(golden_dir, bid),
            settings=settings,
        )
        for bid in ("A", "B", "C")
    }

    steps: list[dict[str, Any]] = []

    # Step 1: A -> 33000 cents net
    res_a = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["A"], settings=settings, renderer=render_candidate_dashboard, operation="demo"
    )
    steps.append(_summarize_step(res_a))
    if res_a.exit_code != EXIT_OK:
        return False, res_a.exit_code, f"Demo failed on batch A: {res_a.message}", steps, None

    # Step 2: B -> 32000 cents net
    res_b = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["B"], settings=settings, renderer=render_candidate_dashboard, operation="demo"
    )
    steps.append(_summarize_step(res_b))
    if res_b.exit_code != EXIT_OK or res_b.frozen_release is None or res_b.pointer is None:
        return False, res_b.exit_code or EXIT_EXECUTION_OR_INTEGRITY, f"Demo failed on batch B: {res_b.message}", steps, None
    b_ptr = res_b.pointer
    b_digest = str(res_b.frozen_release.release_manifest["business_digest"])

    # Step 3: Exact replay of B -> NO_OP with identical pointer!
    res_b_replay = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["B"], settings=settings, renderer=render_candidate_dashboard, operation="demo"
    )
    steps.append(_summarize_step(res_b_replay))
    if res_b_replay.exit_code != EXIT_OK or res_b_replay.status != "NO_OP":
        return False, EXIT_EXECUTION_OR_INTEGRITY, f"Demo replay B did not return NO_OP: {res_b_replay.message}", steps, None

    # Step 4: C MUST fail EXCLUSIVELY with exit code 3, check T10, reason OVER_REFUND!
    res_c = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["C"], settings=settings, renderer=render_candidate_dashboard, operation="demo"
    )
    steps.append(_summarize_step(res_c))
    if not (
        res_c.exit_code == EXIT_CONTRACT_OR_BUSINESS
        and res_c.status == "FAILED"
        and res_c.check_id == "T10"
        and res_c.reason_code == "OVER_REFUND"
    ):
        return (
            False,
            EXIT_EXECUTION_OR_INTEGRITY,
            f"Demo batch C failed with unexpected outcome (exit={res_c.exit_code}, check={res_c.check_id}, reason={res_c.reason_code}); refusing to consume non-T10 failure.",
            steps,
            None,
        )

    # Verify B is STILL active with identical pointer and digest!
    active_after = resolve_active_release(dataset_dir)
    if (
        active_after is None
        or active_after[0] != b_ptr
        or str(active_after[1].release_manifest["business_digest"]) != b_digest
    ):
        return (
            False,
            EXIT_EXECUTION_OR_INTEGRITY,
            "Demo invariant violated: active release pointer changed after rejected batch C.",
            steps,
            None,
        )

    return True, EXIT_OK, "Golden A -> B -> replay B -> rejected C (T10 OVER_REFUND) verified.", steps, b_digest


def run_golden_demo(
    *,
    settings: RuntimeSettings,
    output_path: Path | None = None,
) -> MultiStepRunResult:
    """Safe repeating golden demo per docs/runbook.md.

    - First run (or interrupted A-only recovery): executes A -> B -> replay B -> rejected C in owned golden root.
    - Subsequent runs when expected B is already active: executes the full scenario in an isolated temporary root,
      verifies active B digest matches the rebuilt B digest, and refreshes exports from persistent owned golden evidence.
    """
    dataset_id = "golden"
    dataset_dir = settings.dataset_dir(dataset_id)
    golden_dir = _baseline_golden_dir(settings)
    expected_identity = build_identity_document(
        dataset_id=dataset_id,
        mode="golden",
        base_digest=compute_golden_base_digest(golden_dir),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )

    # Check existing identity compatibility before mutating anything.
    if (dataset_dir / "identity.json").is_file():
        try:
            existing_id = read_dataset_identity(dataset_dir)
        except ManifestError as exc:
            return MultiStepRunResult(
                operation="demo",
                dataset_id=dataset_id,
                mode="golden",
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                message=f"Corrupt identity in 'golden': {exc}. Use --data-root <clean-path>.",
            )
        if existing_id["identity_hash"] != expected_identity["identity_hash"]:
            return MultiStepRunResult(
                operation="demo",
                dataset_id=dataset_id,
                mode="golden",
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                message="Dataset 'golden' has a mismatched identity_hash. Use --data-root <clean-path>.",
            )

    try:
        active_existing = resolve_active_release(dataset_dir)
    except ReleaseIntegrityError as exc:
        return MultiStepRunResult(
            operation="demo",
            dataset_id=dataset_id,
            mode="golden",
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            message=f"Active golden release failed integrity check: {exc}. Use --data-root <clean-path>.",
        )

    repeat_mode = False
    if active_existing is not None:
        accepted_ids = [str(p["batch_id"]) for p in active_existing[1].release_manifest["accepted"]]
        if accepted_ids == ["A", "B"]:
            repeat_mode = True
        elif accepted_ids != ["A"]:
            return MultiStepRunResult(
                operation="demo",
                dataset_id=dataset_id,
                mode="golden",
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                message=(
                    f"Existing dataset 'golden' has unexpected active accepted batches {accepted_ids}; "
                    "expected empty, ['A'], or ['A', 'B']. Use --data-root <clean-path>."
                ),
            )

    if repeat_mode:
        assert active_existing is not None
        owned_b_digest = str(active_existing[1].release_manifest["business_digest"])
        # dbt may briefly retain a compiled-file handle on Windows after the
        # subprocess exits. Ignore only cleanup-time handle races for this
        # disposable rehearsal directory so the verified release is unaffected.
        with tempfile.TemporaryDirectory(
            prefix="travel_dwh_demo_repeat_",
            ignore_cleanup_errors=(os.name == "nt"),
        ) as tmp_dir:
            tmp_settings = resolve_settings(
                repo_root=settings.repo_root,
                env={},
                cli_overrides={
                    "data_root": tmp_dir,
                    "memory_limit": settings.memory_limit,
                    "duckdb_threads": settings.duckdb_threads,
                    "dbt_threads": settings.dbt_threads,
                    "disk_floor_gib": 0.0,
                },
            )
            ok, code, msg, steps, temp_b_digest = _execute_golden_sequence_into_root(
                settings=tmp_settings, dataset_id="golden"
            )
        if not ok:
            return MultiStepRunResult(
                operation="demo",
                dataset_id=dataset_id,
                mode="golden",
                ok=False,
                exit_code=code,
                message=f"Repeat demo isolated rehearsal failed: {msg}",
                active_release_id=active_existing[0].release_id,
                active_generation=active_existing[0].generation,
                business_digest=owned_b_digest,
                step_results=steps,
            )
        if temp_b_digest != owned_b_digest:
            return MultiStepRunResult(
                operation="demo",
                dataset_id=dataset_id,
                mode="golden",
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                message=(
                    f"Repeat demo mismatch: existing owned B digest {owned_b_digest} != "
                    f"isolated rebuilt B digest {temp_b_digest}."
                ),
                active_release_id=active_existing[0].release_id,
                active_generation=active_existing[0].generation,
                business_digest=owned_b_digest,
                step_results=steps,
            )
    else:
        ok, code, msg, steps, _ = _execute_golden_sequence_into_root(
            settings=settings, dataset_id=dataset_id
        )
        if not ok:
            active_now = resolve_active_release(dataset_dir)
            return MultiStepRunResult(
                operation="demo",
                dataset_id=dataset_id,
                mode="golden",
                ok=False,
                exit_code=code,
                message=msg,
                active_release_id=active_now[0].release_id if active_now else None,
                active_generation=active_now[0].generation if active_now else None,
                step_results=steps,
            )

    active_final = resolve_active_release(dataset_dir)
    assert active_final is not None
    rep = rebuild_dataset_report(
        dataset_id=dataset_id,
        settings=settings,
        output_path=output_path,
        allow_public_golden_export=True,
    )
    if not rep.ok:
        return MultiStepRunResult(
            operation="demo",
            dataset_id=dataset_id,
            mode="golden",
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            message=rep.message,
            active_release_id=active_final[0].release_id,
            active_generation=active_final[0].generation,
            business_digest=str(active_final[1].release_manifest["business_digest"]),
            step_results=steps,
            report=rep,
            repeat_demo_verified=repeat_mode,
        )

    final_msg = (
        f"Repeat demo verified against isolated rebuild; owned golden B release '{active_final[0].release_id}' "
        f"(generation {active_final[0].generation}) remains active with C incident preserved."
        if repeat_mode
        else (
            f"Demo completed: golden A -> B -> replay B (NO_OP) -> C rejected (T10 OVER_REFUND); "
            f"active release '{active_final[0].release_id}' (generation {active_final[0].generation}, net $320.00)."
        )
    )
    return MultiStepRunResult(
        operation="demo",
        dataset_id=dataset_id,
        mode="golden",
        ok=True,
        exit_code=EXIT_OK,
        message=final_msg,
        active_release_id=active_final[0].release_id,
        active_generation=active_final[0].generation,
        business_digest=str(active_final[1].release_manifest["business_digest"]),
        step_results=steps,
        report=rep,
        repeat_demo_verified=repeat_mode,
    )
