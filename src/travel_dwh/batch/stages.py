"""Six-stage scheduled CLI protocol (`ingest -> validate -> build -> reconcile -> publish -> report`) with sealed stage receipts."""

from __future__ import annotations

import datetime as dt
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.batch.context import compute_transform_hash, detect_git_revision
from travel_dwh.batch.dbt import (
    DbtInvocationResult,
    ImpactRow,
    generate_run_profile,
    invoke_dbt,
    prepare_candidate_db,
)
from travel_dwh.batch.impact import compute_delta_impact_plan
from travel_dwh.batch.journal import RunJournal
from travel_dwh.batch.lock import DatasetLock, WriterLockError
from travel_dwh.checks.parity import compute_business_digest
from travel_dwh.checks.reconcile import reconcile_candidate_against_raw
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    RuntimeSettings,
    validate_dataset_id,
)
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, format_utc_timestamp
from travel_dwh.ingest.admission import AdmissionIssue, classify_sealed_batches
from travel_dwh.ingest.freshness import validate_batch_timing_and_freshness
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import (
    ManifestError,
    SealedBatch,
    SealingConflictError,
    atomic_write_json,
    build_identity_document,
    compute_golden_base_digest,
    load_sealed_batch,
    read_dataset_identity,
)
from travel_dwh.ingest.quarantine import reconcile_and_persist_quarantine
from travel_dwh.publish.freeze import ReleaseIntegrityError, freeze_release
from travel_dwh.publish.gate import RendererCallable, evaluate_release_gate
from travel_dwh.publish.pointer import (
    PointerCommitError,
    commit_release_pointer,
    resolve_active_release,
)
from travel_dwh.publish.recovery import collect_rejected_batch_ids, reconcile_interrupted_runs
from travel_dwh.report.export import rebuild_dataset_report
from travel_dwh.report.render import render_candidate_dashboard

STAGE_ORDER: tuple[str, ...] = ("ingest", "validate", "build", "reconcile", "publish", "report")
RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{1,120}$")


@dataclass(frozen=True)
class StageExecutionResult:
    """Tiny XCom-safe result emitted by a single scheduled stage invocation."""

    ok: bool
    exit_code: int
    dataset_id: str
    run_id: str
    step: str
    status: str  # SUCCEEDED | NO_OP | FAILED
    cutoff_utc: str
    batch_id: str | None
    receipt_rel_path: str | None
    release_id: str | None
    generation: int | None
    reason_code: str | None
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "exit_code": self.exit_code,
            "dataset_id": self.dataset_id,
            "run_id": self.run_id,
            "step": self.step,
            "status": self.status,
            "cutoff_utc": self.cutoff_utc,
            "batch_id": self.batch_id,
            "receipt_rel_path": self.receipt_rel_path,
            "release_id": self.release_id,
            "generation": self.generation,
            "reason_code": self.reason_code,
            "message": self.message,
        }


def parse_midnight_utc_cutoff(raw: str) -> tuple[dt.datetime, str]:
    """Parse and strictly validate a UTC midnight cutoff string (YYYY-MM-DD or ISO UTC midnight)."""
    text = raw.strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        try:
            d = dt.date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(f"Invalid UTC cutoff date '{raw}': {exc}") from exc
        ts = dt.datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=UTC)
        return ts, format_utc_timestamp(ts)

    norm = text
    if norm.endswith("Z"):
        norm = norm[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(norm)
    except ValueError as exc:
        raise ValueError(f"Invalid UTC cutoff timestamp '{raw}': {exc}") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"Cutoff '{raw}' must include explicit UTC offset or 'Z'.")
    utc_ts = parsed.astimezone(UTC)
    if (utc_ts.hour, utc_ts.minute, utc_ts.second, utc_ts.microsecond) != (0, 0, 0, 0):
        raise ValueError(f"Scheduled cutoff '{raw}' must be exact UTC midnight (00:00:00Z).")
    return utc_ts, format_utc_timestamp(utc_ts)


def _stage_receipt_path(dataset_dir: Path, run_id: str, step: str) -> Path:
    return dataset_dir / "runs" / run_id / "stages" / f"{step}.json"


def _read_stage_receipt(dataset_dir: Path, run_id: str, step: str) -> dict[str, Any] | None:
    path = _stage_receipt_path(dataset_dir, run_id, step)
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _write_stage_receipt(dataset_dir: Path, run_id: str, step: str, payload: dict[str, Any]) -> str:
    path = _stage_receipt_path(dataset_dir, run_id, step)
    atomic_write_json(path, payload)
    return path.relative_to(dataset_dir).as_posix()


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


def _parse_utc(text: str) -> dt.datetime:
    body = text[:-1] if text.endswith("Z") else text
    if "." in body:
        head, frac = body.split(".", 1)
        body = f"{head}.{frac.ljust(6, '0')}"
    return dt.datetime.fromisoformat(body).replace(tzinfo=UTC)


def _resolve_manifest_mapping(
    *,
    cutoff_iso: str,
    cutoff_date: str,
    manifest_map_path: Path | None,
    batch_id: str | None,
    fixture_root: Path | None,
    repo_root: Path,
) -> tuple[str, Path]:
    """Resolve explicit (batch_id, fixture_root) for the given UTC cutoff, rejecting unsupplied dates."""
    if manifest_map_path is not None:
        if not manifest_map_path.is_file():
            raise ValueError(f"Manifest mapping file not found: '{manifest_map_path}'.")
        try:
            mapping = json.loads(manifest_map_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Malformed manifest mapping JSON: {exc}") from exc
        if not isinstance(mapping, dict):
            raise ValueError("Manifest mapping must be a JSON object keyed by UTC cutoff date or timestamp.")
        entry = mapping.get(cutoff_iso) or mapping.get(cutoff_date)
        if entry is None:
            raise LookupError(
                f"No manifest mapping supplied for UTC cutoff '{cutoff_date}' ({cutoff_iso}). "
                "Unsupplied historical days are rejected."
            )
        if isinstance(entry, str):
            resolved_batch = entry
            resolved_root = fixture_root.resolve() if fixture_root else (repo_root / "tests" / "fixtures" / "golden").resolve()
        elif isinstance(entry, dict) and entry.get("batch_id"):
            resolved_batch = str(entry["batch_id"])
            if entry.get("fixture_root"):
                raw_root = Path(str(entry["fixture_root"]))
                resolved_root = raw_root if raw_root.is_absolute() else (manifest_map_path.parent / raw_root).resolve()
            else:
                resolved_root = fixture_root.resolve() if fixture_root else (repo_root / "tests" / "fixtures" / "golden").resolve()
        else:
            raise ValueError(f"Invalid manifest mapping entry for '{cutoff_date}': expected batch_id.")
        return resolved_batch, resolved_root

    if not batch_id:
        raise LookupError(
            f"Neither --manifest-map nor --batch supplied for UTC cutoff '{cutoff_date}'. "
            "Explicit delivery mapping is required."
        )
    resolved_root = fixture_root.resolve() if fixture_root else (repo_root / "tests" / "fixtures" / "golden").resolve()
    return batch_id, resolved_root


def _check_parent_unchanged(
    *,
    dataset_dir: Path,
    expected_parent_release: str | None,
    expected_parent_generation: int,
) -> tuple[bool, str | None, int]:
    active = resolve_active_release(dataset_dir)
    actual_rel = active[0].release_id if active is not None else None
    actual_gen = active[0].generation if active is not None else 0
    return (actual_rel == expected_parent_release and actual_gen == expected_parent_generation), actual_rel, actual_gen


def execute_scheduled_stage(
    *,
    dataset_id: str,
    run_id: str,
    step: str,
    cutoff_utc: str,
    settings: RuntimeSettings,
    batch_id: str | None = None,
    fixture_root: Path | None = None,
    manifest_map: Path | None = None,
    mart_strategy: str = "p0_full",
    renderer: RendererCallable | None = None,
    output_path: Path | None = None,
) -> StageExecutionResult:
    """Execute one explicit scheduled stage under dataset lock with sealed stage receipts and parent-generation checks."""
    valid_ds = validate_dataset_id(dataset_id)
    if step not in STAGE_ORDER:
        return StageExecutionResult(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            dataset_id=valid_ds,
            run_id=run_id,
            step=step,
            status="FAILED",
            cutoff_utc=cutoff_utc,
            batch_id=batch_id,
            receipt_rel_path=None,
            release_id=None,
            generation=None,
            reason_code="INVALID_STAGE",
            message=f"Unsupported stage '{step}'. Expected one of {', '.join(STAGE_ORDER)}.",
        )
    if not RUN_ID_RE.fullmatch(run_id):
        return StageExecutionResult(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            dataset_id=valid_ds,
            run_id=run_id,
            step=step,
            status="FAILED",
            cutoff_utc=cutoff_utc,
            batch_id=batch_id,
            receipt_rel_path=None,
            release_id=None,
            generation=None,
            reason_code="INVALID_RUN_ID",
            message=f"Invalid run_id '{run_id}'. Use letters, digits, '.', '_', or '-'.",
        )
    try:
        cutoff_dt, cutoff_iso = parse_midnight_utc_cutoff(cutoff_utc)
    except ValueError as exc:
        return StageExecutionResult(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            dataset_id=valid_ds,
            run_id=run_id,
            step=step,
            status="FAILED",
            cutoff_utc=cutoff_utc,
            batch_id=batch_id,
            receipt_rel_path=None,
            release_id=None,
            generation=None,
            reason_code="INVALID_CUTOFF",
            message=str(exc),
        )
    cutoff_date = cutoff_dt.date().isoformat()
    dataset_dir = settings.dataset_dir(valid_ds)
    run_dir = dataset_dir / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    effective_renderer = renderer if renderer is not None else render_candidate_dashboard
    transform_hash = compute_transform_hash(settings.repo_root)
    git_rev = detect_git_revision(settings.repo_root)

    # Acquire nonblocking dataset writer lock for this stage; release handle immediately upon exit.
    try:
        lock = DatasetLock(dataset_dir, run_id=run_id, operation=f"stage:{step}")
        lock.acquire()
    except WriterLockError as exc:
        return StageExecutionResult(
            ok=False,
            exit_code=EXIT_TRANSIENT_OR_LOCK,
            dataset_id=valid_ds,
            run_id=run_id,
            step=step,
            status="FAILED",
            cutoff_utc=cutoff_iso,
            batch_id=batch_id,
            receipt_rel_path=None,
            release_id=None,
            generation=None,
            reason_code="WRITER_LOCKED",
            message=str(exc),
        )

    try:
        reconcile_interrupted_runs(dataset_dir, settings, dataset_id=valid_ds)
        active = resolve_active_release(dataset_dir)
        active_rel_id = active[0].release_id if active is not None else None
        active_gen = active[0].generation if active is not None else 0
        active_frozen = active[1] if active is not None else None

        # ====================================================================
        # STAGE 1: INGEST
        # ====================================================================
        if step == "ingest":
            try:
                resolved_batch, resolved_root = _resolve_manifest_mapping(
                    cutoff_iso=cutoff_iso,
                    cutoff_date=cutoff_date,
                    manifest_map_path=manifest_map,
                    batch_id=batch_id,
                    fixture_root=fixture_root,
                    repo_root=settings.repo_root,
                )
            except LookupError as exc:
                rec_rel = _write_stage_receipt(
                    dataset_dir,
                    run_id,
                    step,
                    {
                        "schema_version": SCHEMA_VERSION_V1,
                        "run_id": run_id,
                        "dataset_id": valid_ds,
                        "step": step,
                        "status": "FAILED",
                        "cutoff_utc": cutoff_iso,
                        "reason_code": "MISSING_MANIFEST_MAPPING",
                        "message": str(exc),
                    },
                )
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_CONTRACT_OR_BUSINESS,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step=step,
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=None,
                    receipt_rel_path=rec_rel,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code="MISSING_MANIFEST_MAPPING",
                    message=str(exc),
                )
            except ValueError as exc:
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_USAGE_OR_CONFIG,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step=step,
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=batch_id,
                    receipt_rel_path=None,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code="INVALID_MANIFEST_MAP",
                    message=str(exc),
                )

            try:
                delivery = load_golden_batch_delivery(resolved_root, resolved_batch)
                if delivery.cutoff_utc != cutoff_dt:
                    msg = (
                        f"Delivery batch '{resolved_batch}' declares cutoff {format_utc_timestamp(delivery.cutoff_utc)}, "
                        f"which does not match scheduled cutoff {cutoff_iso}."
                    )
                    rec_rel = _write_stage_receipt(
                        dataset_dir,
                        run_id,
                        step,
                        {
                            "schema_version": SCHEMA_VERSION_V1,
                            "run_id": run_id,
                            "dataset_id": valid_ds,
                            "step": step,
                            "status": "FAILED",
                            "batch_id": resolved_batch,
                            "cutoff_utc": cutoff_iso,
                            "reason_code": "CUTOFF_MISMATCH",
                            "message": msg,
                        },
                    )
                    return StageExecutionResult(
                        ok=False,
                        exit_code=EXIT_CONTRACT_OR_BUSINESS,
                        dataset_id=valid_ds,
                        run_id=run_id,
                        step=step,
                        status="FAILED",
                        cutoff_utc=cutoff_iso,
                        batch_id=resolved_batch,
                        receipt_rel_path=rec_rel,
                        release_id=active_rel_id,
                        generation=active_gen,
                        reason_code="CUTOFF_MISMATCH",
                        message=msg,
                    )
                identity = build_identity_document(
                    dataset_id=valid_ds,
                    mode="golden",
                    base_digest=compute_golden_base_digest(resolved_root),
                    generator_version=None,
                    seed=None,
                    preset=None,
                    business_parameters={"calendar": "2025-01"},
                )
                sealed = seal_batch_delivery(
                    dataset_dir=dataset_dir,
                    identity_doc=identity,
                    delivery=delivery,
                    settings=settings,
                )
            except (SealingConflictError, ManifestError, FileNotFoundError) as exc:
                rec_rel = _write_stage_receipt(
                    dataset_dir,
                    run_id,
                    step,
                    {
                        "schema_version": SCHEMA_VERSION_V1,
                        "run_id": run_id,
                        "dataset_id": valid_ds,
                        "step": step,
                        "status": "FAILED",
                        "batch_id": resolved_batch,
                        "cutoff_utc": cutoff_iso,
                        "reason_code": "INGEST_CONTRACT_ERROR",
                        "message": str(exc),
                    },
                )
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_CONTRACT_OR_BUSINESS,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step=step,
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=resolved_batch,
                    receipt_rel_path=rec_rel,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code="INGEST_CONTRACT_ERROR",
                    message=str(exc),
                )

            is_noop = False
            if active_frozen is not None:
                for pair in active_frozen.release_manifest["accepted"]:
                    if pair["batch_id"] == resolved_batch and pair["manifest_hash"] == sealed.batch_manifest_sha256:
                        is_noop = True
                        break

            journal = RunJournal(
                dataset_dir=dataset_dir,
                dataset_id=valid_ds,
                run_id=run_id,
                operation="stage",
                git_revision=git_rev,
                parameters={
                    "batch_id": resolved_batch,
                    "mart_strategy": mart_strategy,
                    "scheduled_cutoff_utc": cutoff_iso,
                },
                batch_id=resolved_batch,
                parent_release=active_rel_id,
                data_cutoff_utc=cutoff_iso,
            )
            journal.record_step(
                stage="ingest",
                status="NO_OP" if is_noop else "STARTED",
                release_id=active_rel_id if is_noop else None,
                input_rows=sum(int(fm["rows"]) for fm in sealed.feed_manifests.values()),
                evidence={"batch_manifest_sha256": sealed.batch_manifest_sha256},
            )

            receipt = {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": run_id,
                "dataset_id": valid_ds,
                "step": "ingest",
                "status": "NO_OP" if is_noop else "SUCCEEDED",
                "no_op": is_noop,
                "batch_id": resolved_batch,
                "cutoff_utc": cutoff_iso,
                "input_digest": sealed.batch_manifest_sha256,
                "expected_parent_release": active_rel_id,
                "expected_parent_generation": active_gen,
                "mart_strategy": mart_strategy,
                "fixture_root_is_baseline": resolved_root == (settings.repo_root / "tests" / "fixtures" / "golden").resolve(),
                "transform_hash": transform_hash,
            }
            rec_rel = _write_stage_receipt(dataset_dir, run_id, "ingest", receipt)
            return StageExecutionResult(
                ok=True,
                exit_code=EXIT_OK,
                dataset_id=valid_ds,
                run_id=run_id,
                step="ingest",
                status="NO_OP" if is_noop else "SUCCEEDED",
                cutoff_utc=cutoff_iso,
                batch_id=resolved_batch,
                receipt_rel_path=rec_rel,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code=None,
                message=(
                    f"Batch '{resolved_batch}' already active in '{active_rel_id}'; recorded NO_OP."
                    if is_noop
                    else f"Sealed delivery '{resolved_batch}' for cutoff {cutoff_iso}."
                ),
            )

        # For all stages after ingest, require ingest receipt + predecessor receipt!
        ingest_rec = _read_stage_receipt(dataset_dir, run_id, "ingest")
        if ingest_rec is None or ingest_rec.get("status") not in ("SUCCEEDED", "NO_OP"):
            return StageExecutionResult(
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                dataset_id=valid_ds,
                run_id=run_id,
                step=step,
                status="FAILED",
                cutoff_utc=cutoff_iso,
                batch_id=batch_id,
                receipt_rel_path=None,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code="MISSING_STAGE_RECEIPT",
                message=f"Stage '{step}' requires a completed 'ingest' receipt for run '{run_id}'.",
            )
        if ingest_rec.get("cutoff_utc") != cutoff_iso:
            return StageExecutionResult(
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                dataset_id=valid_ds,
                run_id=run_id,
                step=step,
                status="FAILED",
                cutoff_utc=cutoff_iso,
                batch_id=ingest_rec.get("batch_id"),
                receipt_rel_path=None,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code="CUTOFF_MISMATCH",
                message=f"Stage '{step}' cutoff {cutoff_iso} does not match ingest receipt cutoff {ingest_rec.get('cutoff_utc')}.",
            )

        prev_step = STAGE_ORDER[STAGE_ORDER.index(step) - 1]
        prev_rec = _read_stage_receipt(dataset_dir, run_id, prev_step)
        if prev_rec is None or prev_rec.get("status") not in ("SUCCEEDED", "NO_OP"):
            return StageExecutionResult(
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                dataset_id=valid_ds,
                run_id=run_id,
                step=step,
                status="FAILED",
                cutoff_utc=cutoff_iso,
                batch_id=ingest_rec.get("batch_id"),
                receipt_rel_path=None,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code="MISSING_STAGE_RECEIPT",
                message=f"Stage '{step}' requires completed predecessor stage '{prev_step}' for run '{run_id}'.",
            )

        rec_batch_id = str(ingest_rec["batch_id"])
        rec_input_digest = str(ingest_rec["input_digest"])
        expected_parent_rel = ingest_rec.get("expected_parent_release")
        expected_parent_gen = int(ingest_rec.get("expected_parent_generation", 0))
        rec_mart_strategy = str(ingest_rec.get("mart_strategy", mart_strategy))

        # Check parent generation invariant!
        # - For validate, build, reconcile, publish: active pointer MUST still match expected_parent_release & expected_parent_generation!
        # - For report: active pointer MUST match committed release from publish (or expected_parent if NO_OP)!
        if step != "report":
            same_parent, actual_rel, actual_gen = _check_parent_unchanged(
                dataset_dir=dataset_dir,
                expected_parent_release=expected_parent_rel,
                expected_parent_generation=expected_parent_gen,
            )
            if not same_parent:
                msg = (
                    f"Stale parent generation detected in stage '{step}' for run '{run_id}': "
                    f"expected ({expected_parent_rel}, gen={expected_parent_gen}), "
                    f"observed ({actual_rel}, gen={actual_gen})."
                )
                rec_rel = _write_stage_receipt(
                    dataset_dir,
                    run_id,
                    step,
                    {
                        "schema_version": SCHEMA_VERSION_V1,
                        "run_id": run_id,
                        "dataset_id": valid_ds,
                        "step": step,
                        "status": "FAILED",
                        "batch_id": rec_batch_id,
                        "cutoff_utc": cutoff_iso,
                        "input_digest": rec_input_digest,
                        "expected_parent_release": expected_parent_rel,
                        "expected_parent_generation": expected_parent_gen,
                        "observed_parent_release": actual_rel,
                        "observed_parent_generation": actual_gen,
                        "reason_code": "STALE_PARENT_GENERATION",
                        "message": msg,
                    },
                )
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step=step,
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=rec_batch_id,
                    receipt_rel_path=rec_rel,
                    release_id=actual_rel,
                    generation=actual_gen,
                    reason_code="STALE_PARENT_GENERATION",
                    message=msg,
                )

        # Pass-through NO_OP across stages cleanly!
        if ingest_rec.get("no_op") is True:
            noop_payload = {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": run_id,
                "dataset_id": valid_ds,
                "step": step,
                "status": "NO_OP",
                "no_op": True,
                "batch_id": rec_batch_id,
                "cutoff_utc": cutoff_iso,
                "input_digest": rec_input_digest,
                "expected_parent_release": expected_parent_rel,
                "expected_parent_generation": expected_parent_gen,
                "committed_release_id": expected_parent_rel,
                "committed_generation": expected_parent_gen,
            }
            if step == "report" and active_rel_id is not None:
                # Still ensure derived report exists on report stage.
                rebuild_dataset_report(
                    dataset_id=valid_ds,
                    settings=settings,
                    output_path=output_path,
                    allow_public_golden_export=(
                        valid_ds == "golden" and bool(ingest_rec.get("fixture_root_is_baseline", False))
                    ),
                )
            rec_rel = _write_stage_receipt(dataset_dir, run_id, step, noop_payload)
            return StageExecutionResult(
                ok=True,
                exit_code=EXIT_OK,
                dataset_id=valid_ds,
                run_id=run_id,
                step=step,
                status="NO_OP",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code=None,
                message=f"Stage '{step}' recorded NO_OP for already-active batch '{rec_batch_id}'.",
            )

        # Helper to load prior accepted sealed batches + incoming sealed batch (verifying input_digest!)
        def _load_candidate_batches() -> tuple[list[SealedBatch], SealedBatch, dict[str, str], dict[str, SealedBatch]]:
            sealed_inc = load_sealed_batch(dataset_dir, rec_batch_id, verify=True)
            if sealed_inc.batch_manifest_sha256 != rec_input_digest:
                raise ReleaseIntegrityError(
                    f"Sealed manifest digest changed for '{rec_batch_id}' between stages."
                )
            accepted_list: list[SealedBatch] = []
            acc_repl: dict[str, str] = {}
            if active_frozen is not None:
                for pair in active_frozen.release_manifest["accepted"]:
                    sb = load_sealed_batch(dataset_dir, str(pair["batch_id"]), verify=True)
                    if sb.batch_manifest_sha256 != pair["manifest_hash"]:
                        raise ReleaseIntegrityError(f"Accepted batch '{sb.batch_id}' digest mismatch.")
                    accepted_list.append(sb)
                    if sb.batch_manifest.get("replaces_batch_id"):
                        acc_repl[str(sb.batch_manifest["replaces_batch_id"])] = sb.batch_id
            rej_map: dict[str, SealedBatch] = {}
            for rej_id in collect_rejected_batch_ids(dataset_dir):
                if rej_id == rec_batch_id or any(b.batch_id == rej_id for b in accepted_list):
                    continue
                try:
                    rej_map[rej_id] = load_sealed_batch(dataset_dir, rej_id, verify=False)
                except Exception:
                    pass
            return accepted_list, sealed_inc, acc_repl, rej_map

        journal = RunJournal(
            dataset_dir=dataset_dir,
            dataset_id=valid_ds,
            run_id=run_id,
            operation="stage",
            git_revision=git_rev,
            parameters={"batch_id": rec_batch_id, "mart_strategy": rec_mart_strategy, "scheduled_cutoff_utc": cutoff_iso},
            batch_id=rec_batch_id,
            parent_release=expected_parent_rel,
            data_cutoff_utc=cutoff_iso,
        )

        # ====================================================================
        # STAGE 2: VALIDATE
        # ====================================================================
        if step == "validate":
            accepted_sealed, sealed_inc, acc_repl, rej_map = _load_candidate_batches()
            candidate_batches = [*accepted_sealed, sealed_inc]
            parent_cutoff = _parse_utc(active_frozen.release_manifest["cutoff_utc"]) if active_frozen else None

            admission = classify_sealed_batches(candidate_batches, settings)
            timing = validate_batch_timing_and_freshness(
                incoming_batch=sealed_inc,
                admission_result=admission,
                parent_cutoff_utc=parent_cutoff,
                accepted_batches=accepted_sealed,
                rejected_batches=rej_map,
                accepted_replacements=acc_repl,
            )

            use_incremental = (
                active_frozen is not None
                and active_frozen.release_manifest.get("transform_hash") == transform_hash
            )
            parent_db_for_copy = (active_frozen.release_dir / "warehouse.duckdb") if use_incremental and active_frozen else None
            if use_incremental:
                plan = compute_delta_impact_plan(
                    run_id=run_id,
                    parent_db=parent_db_for_copy,
                    admission=admission,
                    delta_batch_ids=[rec_batch_id],
                )
                impact_rows_data = [
                    {
                        "entity": r.entity,
                        "entity_key": r.entity_key,
                        "side": r.side,
                        "reasons_json": r.reasons_json,
                    }
                    for r in plan.rows
                ]
                changed_keys = plan.total_changed_keys
            else:
                impact_rows_data = []
                changed_keys = sum(
                    acct.accepted_unique for (bid, _), acct in admission.accounting.items() if bid == rec_batch_id
                )

            atomic_write_json(run_dir / "stages" / "impact_rows.json", {"rows": impact_rows_data})

            in_rows = sum(acct.physical_rows for (bid, _), acct in admission.accounting.items() if bid == rec_batch_id)
            dup_rows = sum(acct.replay_rows for (bid, _), acct in admission.accounting.items() if bid == rec_batch_id)
            counts_by_feed = {
                feed: {
                    "physical": acct.physical_rows,
                    "accepted": acct.accepted_unique,
                    "replay": acct.replay_rows,
                    "quarantined": acct.quarantined_rows,
                }
                for (bid, feed), acct in admission.accounting.items()
                if bid == rec_batch_id
            }

            if not (admission.ok and timing.ok):
                q_art = reconcile_and_persist_quarantine(
                    dataset_dir=dataset_dir,
                    run_id=run_id,
                    admission_result=admission,
                    additional_row_issues=list(timing.row_issues),
                    batch_level_failures=timing.blocking_failures,
                )
                quar_count = sum(
                    acct.quarantined_rows
                    for (bid, _), acct in q_art.reconciled_accounting.items()
                    if bid == rec_batch_id
                )
                reason = timing.blocking_failures[0].reason_code if timing.blocking_failures else "ADMISSION_REJECTED"
                msg = timing.blocking_failures[0].message if timing.blocking_failures else "Admission validation failed."
                journal.record_step(
                    stage="validate",
                    status="FAILED",
                    input_rows=in_rows,
                    duplicates=dup_rows,
                    quarantined_rows=quar_count,
                    changed_keys=0,
                    counts_by_feed=counts_by_feed,
                    reason_code=reason,
                    error_summary=msg,
                )
                rec_rel = _write_stage_receipt(
                    dataset_dir,
                    run_id,
                    "validate",
                    {
                        "schema_version": SCHEMA_VERSION_V1,
                        "run_id": run_id,
                        "dataset_id": valid_ds,
                        "step": "validate",
                        "status": "FAILED",
                        "batch_id": rec_batch_id,
                        "cutoff_utc": cutoff_iso,
                        "input_digest": rec_input_digest,
                        "expected_parent_release": expected_parent_rel,
                        "expected_parent_generation": expected_parent_gen,
                        "reason_code": reason,
                        "message": msg,
                    },
                )
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_CONTRACT_OR_BUSINESS,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step="validate",
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=rec_batch_id,
                    receipt_rel_path=rec_rel,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code=reason,
                    message=msg,
                )

            journal.record_step(
                stage="validate",
                status="RUNNING",
                input_rows=in_rows,
                duplicates=dup_rows,
                changed_keys=changed_keys,
                counts_by_feed=counts_by_feed,
                evidence={"late_business_events": timing.late_business_events, "use_incremental": use_incremental},
            )
            rec_rel = _write_stage_receipt(
                dataset_dir,
                run_id,
                "validate",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "dataset_id": valid_ds,
                    "step": "validate",
                    "status": "SUCCEEDED",
                    "batch_id": rec_batch_id,
                    "cutoff_utc": cutoff_iso,
                    "input_digest": rec_input_digest,
                    "expected_parent_release": expected_parent_rel,
                    "expected_parent_generation": expected_parent_gen,
                    "use_incremental": use_incremental,
                    "changed_keys": changed_keys,
                    "input_rows": in_rows,
                    "duplicates": dup_rows,
                    "counts_by_feed": counts_by_feed,
                    "late_business_events": timing.late_business_events,
                },
            )
            return StageExecutionResult(
                ok=True,
                exit_code=EXIT_OK,
                dataset_id=valid_ds,
                run_id=run_id,
                step="validate",
                status="SUCCEEDED",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code=None,
                message=f"Validated batch '{rec_batch_id}' ({in_rows} rows, {dup_rows} replays, {changed_keys} impacted keys).",
            )

        # ====================================================================
        # STAGE 3: BUILD
        # ====================================================================
        if step == "build":
            accepted_sealed, sealed_inc, _, _ = _load_candidate_batches()
            candidate_batches = [*accepted_sealed, sealed_inc]
            admission = classify_sealed_batches(candidate_batches, settings)
            identity_doc = read_dataset_identity(dataset_dir)

            use_incremental = bool(prev_rec.get("use_incremental", False))
            parent_db_for_copy = (active_frozen.release_dir / "warehouse.duckdb") if use_incremental and active_frozen else None
            impact_doc = json.loads((run_dir / "stages" / "impact_rows.json").read_text(encoding="utf-8"))
            impact_rows = [
                ImpactRow(
                    entity=str(r["entity"]),
                    entity_key=str(r["entity_key"]),
                    side=str(r["side"]),
                    reasons_json=str(r["reasons_json"]),
                )
                for r in impact_doc.get("rows", [])
            ]

            candidate_db, eff_settings = prepare_candidate_db(
                run_dir=run_dir,
                sealed_batches=candidate_batches,
                dispositions=admission.dispositions,
                settings=settings,
                parent_release_db=parent_db_for_copy if use_incremental else None,
                append_batches_only=[sealed_inc] if use_incremental else None,
                impact_rows=impact_rows,
            )
            profiles_path = generate_run_profile(run_dir=run_dir, candidate_db=candidate_db, settings=settings)
            cal_start, cal_end = _calendar_bounds(candidate_batches)
            dbt_vars = {
                "cutoff_utc": cutoff_iso,
                "dataset_mode": identity_doc["mode"],
                "incremental_mode": use_incremental,
                "mart_strategy": rec_mart_strategy,
                "calendar_start": cal_start,
                "calendar_end": cal_end,
            }
            parse_res = invoke_dbt(
                subcommand=["parse"],
                invocation_name="01_parse",
                run_dir=run_dir,
                profiles_dir=profiles_path.parent,
                settings=settings,
                dbt_vars=dbt_vars,
            )
            build_res: DbtInvocationResult | None = None
            if parse_res.returncode == 0:
                build_res = invoke_dbt(
                    subcommand=["build"],
                    invocation_name="02_build",
                    run_dir=run_dir,
                    profiles_dir=profiles_path.parent,
                    settings=settings,
                    dbt_vars=dbt_vars,
                    full_refresh=not use_incremental,
                )
                if build_res.returncode == 0:
                    invoke_dbt(
                        subcommand=["docs", "generate"],
                        invocation_name="03_docs",
                        run_dir=run_dir,
                        profiles_dir=profiles_path.parent,
                        settings=settings,
                        dbt_vars=dbt_vars,
                    )

            build_ok = (
                parse_res.returncode == 0
                and build_res is not None
                and build_res.returncode == 0
                and len(build_res.failed_nodes) == 0
                and len(build_res.skipped_nodes) == 0
            )
            if not build_ok:
                failed_nodes = list(build_res.failed_nodes) if build_res is not None else ["dbt_parse"]
                is_over_refund = any("t10_over_refund" in n for n in failed_nodes)
                reason = "OVER_REFUND" if is_over_refund else "DBT_BUILD_FAILED"
                extra_issues: list[AdmissionIssue] = []
                if is_over_refund and candidate_db.is_file():
                    over_cap: dict[str, tuple[str, int, int]] = {}
                    try:
                        qconn = duckdb.connect(str(candidate_db), read_only=True)
                        try:
                            for rid, pid, cum_c, cap_c in qconn.execute(
                                """
                                WITH caps AS (
                                    SELECT r.payment_id, p.captured_cents,
                                           CAST(SUM(r.effective_refund_cents) AS BIGINT) AS cum_c
                                    FROM facts.fact_refunds r
                                    JOIN facts.fact_payments p ON r.payment_id = p.payment_id
                                    WHERE r.status = 'SUCCEEDED'
                                    GROUP BY r.payment_id, p.captured_cents
                                    HAVING SUM(r.effective_refund_cents) > p.captured_cents
                                )
                                SELECT fr.refund_id, c.payment_id, c.cum_c, c.captured_cents
                                FROM facts.fact_refunds fr
                                JOIN caps c ON fr.payment_id = c.payment_id
                                """
                            ).fetchall():
                                over_cap[str(rid)] = (str(pid), int(cum_c), int(cap_c))
                        finally:
                            qconn.close()
                    except duckdb.Error:
                        pass
                    for disp in admission.dispositions:
                        if disp.batch_id == rec_batch_id and disp.feed == "refunds" and disp.disposition == "ACCEPTED":
                            rid_str = ""
                            try:
                                pk = json.loads(disp.business_key_json)
                                if isinstance(pk, list) and pk:
                                    rid_str = str(pk[0])
                            except (TypeError, ValueError):
                                pass
                            det = over_cap.get(rid_str)
                            if det is not None:
                                pid, cum_c, cap_c = det
                                extra_issues.append(
                                    AdmissionIssue(
                                        check_id="T10",
                                        reason_code="OVER_REFUND",
                                        batch_id=rec_batch_id,
                                        feed="refunds",
                                        source_file=disp.source_file,
                                        source_row_number=disp.source_row_number,
                                        business_key=disp.business_key_json,
                                        message=f"Payment {pid} cumulative successful refunds ${cum_c / 100:.2f} exceed captured amount ${cap_c / 100:.2f}.",
                                        observed=f"payment_id={pid} cumulative_refund_cents={cum_c} (${cum_c / 100:.2f})",
                                        expected=f"<= captured_cap_cents={cap_c} (${cap_c / 100:.2f})",
                                    )
                                )
                q_art = reconcile_and_persist_quarantine(
                    dataset_dir=dataset_dir,
                    run_id=run_id,
                    admission_result=admission,
                    additional_row_issues=extra_issues,
                    batch_level_failures=(),
                )
                quar_count = sum(
                    acct.quarantined_rows
                    for (bid, _), acct in q_art.reconciled_accounting.items()
                    if bid == rec_batch_id
                )
                msg = f"dbt build failed for batch '{rec_batch_id}': failed_nodes={failed_nodes}."
                journal.record_step(
                    stage="build",
                    status="FAILED",
                    input_rows=int(prev_rec.get("input_rows", 0)),
                    duplicates=int(prev_rec.get("duplicates", 0)),
                    quarantined_rows=quar_count,
                    changed_keys=0,
                    counts_by_feed=prev_rec.get("counts_by_feed"),
                    reason_code=reason,
                    error_summary=msg,
                    evidence={
                        "failed_nodes": failed_nodes,
                        "quarantine_path": q_art.evidence_rel_path,
                    },
                )
                rec_rel = _write_stage_receipt(
                    dataset_dir,
                    run_id,
                    "build",
                    {
                        "schema_version": SCHEMA_VERSION_V1,
                        "run_id": run_id,
                        "dataset_id": valid_ds,
                        "step": "build",
                        "status": "FAILED",
                        "batch_id": rec_batch_id,
                        "cutoff_utc": cutoff_iso,
                        "input_digest": rec_input_digest,
                        "expected_parent_release": expected_parent_rel,
                        "expected_parent_generation": expected_parent_gen,
                        "reason_code": reason,
                        "failed_nodes": failed_nodes,
                        "message": msg,
                    },
                )
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_CONTRACT_OR_BUSINESS if is_over_refund else EXIT_EXECUTION_OR_INTEGRITY,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step="build",
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=rec_batch_id,
                    receipt_rel_path=rec_rel,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code=reason,
                    message=msg,
                )

            passed_count = (
                sum(1 for st in build_res.node_statuses.values() if st in ("pass", "success"))
                if build_res is not None
                else 0
            )
            journal.record_step(
                stage="build",
                status="RUNNING",
                input_rows=int(prev_rec.get("input_rows", 0)),
                duplicates=int(prev_rec.get("duplicates", 0)),
                changed_keys=int(prev_rec.get("changed_keys", 0)),
                counts_by_feed=prev_rec.get("counts_by_feed"),
                evidence={"dbt_nodes_passed": passed_count},
            )
            rec_rel = _write_stage_receipt(
                dataset_dir,
                run_id,
                "build",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "dataset_id": valid_ds,
                    "step": "build",
                    "status": "SUCCEEDED",
                    "batch_id": rec_batch_id,
                    "cutoff_utc": cutoff_iso,
                    "input_digest": rec_input_digest,
                    "expected_parent_release": expected_parent_rel,
                    "expected_parent_generation": expected_parent_gen,
                    "candidate_db_rel": candidate_db.relative_to(dataset_dir).as_posix(),
                    "effective_duckdb_settings": eff_settings,
                    "use_incremental": use_incremental,
                    "mart_strategy": rec_mart_strategy,
                    "transform_hash": transform_hash,
                },
            )
            return StageExecutionResult(
                ok=True,
                exit_code=EXIT_OK,
                dataset_id=valid_ds,
                run_id=run_id,
                step="build",
                status="SUCCEEDED",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code=None,
                message=f"Built candidate warehouse for batch '{rec_batch_id}' ({passed_count} dbt nodes passed).",
            )

        # ====================================================================
        # STAGE 4: RECONCILE
        # ====================================================================
        if step == "reconcile":
            val_rec = _read_stage_receipt(dataset_dir, run_id, "validate") or {}
            accepted_sealed, sealed_inc, acc_repl, rej_map = _load_candidate_batches()
            candidate_batches = [*accepted_sealed, sealed_inc]
            admission = classify_sealed_batches(candidate_batches, settings)
            parent_cutoff = _parse_utc(active_frozen.release_manifest["cutoff_utc"]) if active_frozen else None
            timing = validate_batch_timing_and_freshness(
                incoming_batch=sealed_inc,
                admission_result=admission,
                parent_cutoff_utc=parent_cutoff,
                accepted_batches=accepted_sealed,
                rejected_batches=rej_map,
                accepted_replacements=acc_repl,
            )
            identity_doc = read_dataset_identity(dataset_dir)
            candidate_db = dataset_dir / str(prev_rec["candidate_db_rel"])
            reconciliation, _ = reconcile_candidate_against_raw(
                candidate_db=candidate_db,
                sealed_batches=candidate_batches,
                settings=settings,
            )
            # Reconstruct lightweight pass dbt summaries from persisted run_results.json!
            parse_dir = run_dir / "evidence" / "dbt" / "01_parse"
            build_dir = run_dir / "evidence" / "dbt" / "02_build"
            parse_stub = DbtInvocationResult(
                name="01_parse",
                command=("dbt", "parse"),
                returncode=0,
                stdout="",
                stderr="",
                evidence_dir=parse_dir,
                manifest_path=parse_dir / "manifest.json" if (parse_dir / "manifest.json").is_file() else None,
                run_results_path=None,
                catalog_path=None,
                node_statuses={},
                skipped_nodes=(),
                failed_nodes=(),
            )
            build_rr = build_dir / "run_results.json"
            node_statuses: dict[str, str] = {}
            if build_rr.is_file():
                rr_doc = json.loads(build_rr.read_text(encoding="utf-8"))
                for r in rr_doc.get("results", []):
                    uid = r.get("unique_id")
                    st = r.get("status")
                    if uid and st:
                        node_statuses[str(uid)] = str(st)
            build_stub = DbtInvocationResult(
                name="02_build",
                command=("dbt", "build"),
                returncode=0,
                stdout="",
                stderr="",
                evidence_dir=build_dir,
                manifest_path=build_dir / "manifest.json" if (build_dir / "manifest.json").is_file() else None,
                run_results_path=build_rr if build_rr.is_file() else None,
                catalog_path=None,
                node_statuses=node_statuses,
                skipped_nodes=(),
                failed_nodes=(),
            )
            render_ctx = {
                "dataset_id": valid_ds,
                "mode": identity_doc["mode"],
                "batch_id": rec_batch_id,
                "cutoff_utc": cutoff_iso,
                "run_id": run_id,
                "parent_release": expected_parent_rel,
                "accepted_batches": [b.batch_id for b in candidate_batches],
                "dataset_dir": dataset_dir,
                "settings": settings,
                "sealed_batches": candidate_batches,
                "reconciliation": reconciliation,
            }
            gate = evaluate_release_gate(
                run_id=run_id,
                dataset_id=valid_ds,
                batch_id=rec_batch_id,
                candidate_db=candidate_db,
                admission=admission,
                timing=timing,
                dbt_parse=parse_stub,
                dbt_build=build_stub,
                reconciliation=reconciliation,
                renderer=effective_renderer,
                render_context=render_ctx,
                evidence_prefix=f"runs/{run_id}/evidence",
            )
            atomic_write_json(
                run_dir / "evidence" / "checks.json",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "batch_id": rec_batch_id,
                    "passed": gate.passed,
                    "primary_check_id": gate.primary_check_id,
                    "primary_reason_code": gate.primary_reason_code,
                    "checks": gate.check_records,
                },
            )
            atomic_write_json(run_dir / "evidence" / "reconciliation.json", reconciliation.to_dict())

            if not gate.passed:
                gate_msg = f"Release gate failed ({gate.primary_check_id}: {gate.primary_reason_code})."
                journal.record_step(
                    stage="reconcile",
                    status="FAILED",
                    input_rows=int(val_rec.get("input_rows", 0)),
                    duplicates=int(val_rec.get("duplicates", 0)),
                    changed_keys=0,
                    reason_code=gate.primary_reason_code,
                    error_summary=gate_msg,
                )
                rec_rel = _write_stage_receipt(
                    dataset_dir,
                    run_id,
                    "reconcile",
                    {
                        "schema_version": SCHEMA_VERSION_V1,
                        "run_id": run_id,
                        "dataset_id": valid_ds,
                        "step": "reconcile",
                        "status": "FAILED",
                        "batch_id": rec_batch_id,
                        "cutoff_utc": cutoff_iso,
                        "input_digest": rec_input_digest,
                        "expected_parent_release": expected_parent_rel,
                        "expected_parent_generation": expected_parent_gen,
                        "reason_code": gate.primary_reason_code,
                        "message": gate_msg,
                    },
                )
                fail_code = (
                    EXIT_CONTRACT_OR_BUSINESS
                    if gate.primary_reason_code in ("OVER_REFUND", "KEY_CONFLICT", "SCHEMA_INVALID", "LATE_OR_MISSING_FEED")
                    else EXIT_EXECUTION_OR_INTEGRITY
                )
                return StageExecutionResult(
                    ok=False,
                    exit_code=fail_code,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step="reconcile",
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=rec_batch_id,
                    receipt_rel_path=rec_rel,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code=gate.primary_reason_code,
                    message=gate_msg,
                )

            digest_res = compute_business_digest(candidate_db, settings)
            atomic_write_json(
                run_dir / "evidence" / "business_digest.json",
                {
                    "business_digest": digest_res.business_digest,
                    "relations": [
                        {"relation": r.full_name, "row_count": r.row_count, "stream_digest": r.stream_digest}
                        for r in digest_res.relations
                    ],
                },
            )
            # Persist rendered HTML bytes & metadata under run stages so publish can freeze cleanly!
            if gate.render_output is not None:
                (run_dir / "stages" / "candidate_index.html").write_bytes(gate.render_output.html_bytes)
                atomic_write_json(
                    run_dir / "stages" / "candidate_render_meta.json",
                    {
                        "payload_digest": gate.render_output.payload_digest,
                        "t27_passed": gate.render_output.t27_passed,
                        "t28_passed": gate.render_output.t28_passed,
                        "t27_detail": gate.render_output.t27_detail,
                        "t28_detail": gate.render_output.t28_detail,
                    },
                )

            journal.record_step(
                stage="reconcile",
                status="RUNNING",
                input_rows=int(val_rec.get("input_rows", 0)),
                duplicates=int(val_rec.get("duplicates", 0)),
                changed_keys=int(val_rec.get("changed_keys", 0)),
                counts_by_feed=val_rec.get("counts_by_feed"),
                evidence={"business_digest": digest_res.business_digest, "totals": reconciliation.totals},
            )
            rec_rel = _write_stage_receipt(
                dataset_dir,
                run_id,
                "reconcile",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "dataset_id": valid_ds,
                    "step": "reconcile",
                    "status": "SUCCEEDED",
                    "batch_id": rec_batch_id,
                    "cutoff_utc": cutoff_iso,
                    "input_digest": rec_input_digest,
                    "expected_parent_release": expected_parent_rel,
                    "expected_parent_generation": expected_parent_gen,
                    "candidate_db_rel": str(prev_rec["candidate_db_rel"]),
                    "business_digest": digest_res.business_digest,
                    "totals": reconciliation.totals,
                    "gate_passed": True,
                },
            )
            return StageExecutionResult(
                ok=True,
                exit_code=EXIT_OK,
                dataset_id=valid_ds,
                run_id=run_id,
                step="reconcile",
                status="SUCCEEDED",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code=None,
                message=f"Reconciled batch '{rec_batch_id}' with 0 discrepancies (digest {digest_res.business_digest[:12]}...).",
            )

        # ====================================================================
        # STAGE 5: PUBLISH
        # ====================================================================
        if step == "publish":
            val_rec = _read_stage_receipt(dataset_dir, run_id, "validate") or {}
            build_rec = _read_stage_receipt(dataset_dir, run_id, "build") or {}
            accepted_sealed, sealed_inc, _, _ = _load_candidate_batches()
            candidate_batches = [*accepted_sealed, sealed_inc]
            identity_doc = read_dataset_identity(dataset_dir)
            candidate_db = dataset_dir / str(prev_rec["candidate_db_rel"])
            reconcile_doc = json.loads((run_dir / "evidence" / "reconciliation.json").read_text(encoding="utf-8"))
            checks_doc = json.loads((run_dir / "evidence" / "checks.json").read_text(encoding="utf-8"))

            from travel_dwh.checks.reconcile import ReconciliationReport
            from travel_dwh.publish.gate import GateEvaluation, RenderOutput

            html_path = run_dir / "stages" / "candidate_index.html"
            meta_path = run_dir / "stages" / "candidate_render_meta.json"
            render_out: RenderOutput | None = None
            if html_path.is_file() and meta_path.is_file():
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                render_out = RenderOutput(
                    html_bytes=html_path.read_bytes(),
                    payload_digest=str(meta["payload_digest"]),
                    t27_passed=bool(meta["t27_passed"]),
                    t28_passed=bool(meta["t28_passed"]),
                    t27_detail=str(meta["t27_detail"]),
                    t28_detail=str(meta["t28_detail"]),
                )
            gate_stub = GateEvaluation(
                passed=True,
                primary_reason_code=None,
                primary_check_id=None,
                check_records=list(checks_doc.get("checks", [])),
                render_output=render_out,
            )
            reconcile_stub = ReconciliationReport(
                batch_ids=tuple(str(b) for b in reconcile_doc.get("batch_ids", [])),
                oracle_ok=bool(reconcile_doc.get("oracle_ok", True)),
                totals=dict(reconcile_doc.get("totals", {})),
            )
            frozen = freeze_release(
                dataset_dir=dataset_dir,
                dataset_id=valid_ds,
                run_id=run_id,
                identity_hash=str(identity_doc["identity_hash"]),
                transform_hash=transform_hash,
                parent_release=expected_parent_rel,
                cutoff_utc=cutoff_iso,
                accepted_batches=candidate_batches,
                candidate_db=candidate_db,
                gate=gate_stub,
                reconciliation=reconcile_stub,
                settings=settings,
                extra_evidence={
                    "effective_duckdb_settings": build_rec.get("effective_duckdb_settings"),
                    "use_incremental": build_rec.get("use_incremental"),
                    "mart_strategy": rec_mart_strategy,
                    "late_business_events": val_rec.get("late_business_events", 0),
                    "counts_by_feed": val_rec.get("counts_by_feed"),
                },
            )
            try:
                new_ptr = commit_release_pointer(
                    dataset_dir=dataset_dir,
                    dataset_id=valid_ds,
                    frozen=frozen,
                    expected_parent=active[0] if active is not None else None,
                    max_transient_attempts=1,  # No stacked internal retries when orchestrated via stage!
                )
            except PointerCommitError as exc:
                return StageExecutionResult(
                    ok=False,
                    exit_code=EXIT_TRANSIENT_OR_LOCK if exc.transient else EXIT_EXECUTION_OR_INTEGRITY,
                    dataset_id=valid_ds,
                    run_id=run_id,
                    step="publish",
                    status="FAILED",
                    cutoff_utc=cutoff_iso,
                    batch_id=rec_batch_id,
                    receipt_rel_path=None,
                    release_id=active_rel_id,
                    generation=active_gen,
                    reason_code="POINTER_COMMIT_ERROR",
                    message=str(exc),
                )

            journal.record_step(
                stage="publish",
                status="SUCCEEDED",
                release_id=frozen.release_id,
                input_rows=int(val_rec.get("input_rows", 0)),
                duplicates=int(val_rec.get("duplicates", 0)),
                quarantined_rows=0,
                changed_keys=int(val_rec.get("changed_keys", 0)),
                counts_by_feed=val_rec.get("counts_by_feed"),
                evidence={
                    "release_id": frozen.release_id,
                    "generation": new_ptr.generation,
                    "release_hash": frozen.release_hash,
                    "business_digest": frozen.release_manifest["business_digest"],
                },
            )
            rec_rel = _write_stage_receipt(
                dataset_dir,
                run_id,
                "publish",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "dataset_id": valid_ds,
                    "step": "publish",
                    "status": "SUCCEEDED",
                    "batch_id": rec_batch_id,
                    "cutoff_utc": cutoff_iso,
                    "input_digest": rec_input_digest,
                    "expected_parent_release": expected_parent_rel,
                    "expected_parent_generation": expected_parent_gen,
                    "committed_release_id": frozen.release_id,
                    "committed_generation": new_ptr.generation,
                    "business_digest": frozen.release_manifest["business_digest"],
                },
            )
            return StageExecutionResult(
                ok=True,
                exit_code=EXIT_OK,
                dataset_id=valid_ds,
                run_id=run_id,
                step="publish",
                status="SUCCEEDED",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=frozen.release_id,
                generation=new_ptr.generation,
                reason_code=None,
                message=f"Published release '{frozen.release_id}' (generation {new_ptr.generation}).",
            )

        # ====================================================================
        # STAGE 6: REPORT (accepts matching committed release for post-commit repair!)
        # ====================================================================
        committed_rel = prev_rec.get("committed_release_id")
        committed_gen = int(prev_rec.get("committed_generation", 0))
        if active_rel_id != committed_rel or active_gen != committed_gen:
            msg = (
                f"Stage 'report' invalidated by concurrent publisher: expected committed release "
                f"({committed_rel}, gen={committed_gen}), observed ({active_rel_id}, gen={active_gen})."
            )
            rec_rel = _write_stage_receipt(
                dataset_dir,
                run_id,
                "report",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "dataset_id": valid_ds,
                    "step": "report",
                    "status": "FAILED",
                    "batch_id": rec_batch_id,
                    "cutoff_utc": cutoff_iso,
                    "reason_code": "STALE_PARENT_GENERATION",
                    "message": msg,
                },
            )
            return StageExecutionResult(
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                dataset_id=valid_ds,
                run_id=run_id,
                step="report",
                status="FAILED",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=active_rel_id,
                generation=active_gen,
                reason_code="STALE_PARENT_GENERATION",
                message=msg,
            )

        # Release writer lock before rebuild_dataset_report acquires export lock? Keep lock or release safely.
        rep = rebuild_dataset_report(
            dataset_id=valid_ds,
            settings=settings,
            output_path=output_path,
            allow_public_golden_export=(
                valid_ds == "golden" and bool(ingest_rec.get("fixture_root_is_baseline", False))
            ),
        )
        if not rep.ok:
            rec_rel = _write_stage_receipt(
                dataset_dir,
                run_id,
                "report",
                {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "dataset_id": valid_ds,
                    "step": "report",
                    "status": "FAILED",
                    "batch_id": rec_batch_id,
                    "cutoff_utc": cutoff_iso,
                    "committed_release_id": committed_rel,
                    "reason_code": "REPORT_REBUILD_FAILED",
                    "message": rep.message,
                },
            )
            return StageExecutionResult(
                ok=False,
                exit_code=EXIT_EXECUTION_OR_INTEGRITY,
                dataset_id=valid_ds,
                run_id=run_id,
                step="report",
                status="FAILED",
                cutoff_utc=cutoff_iso,
                batch_id=rec_batch_id,
                receipt_rel_path=rec_rel,
                release_id=committed_rel,
                generation=committed_gen,
                reason_code="REPORT_REBUILD_FAILED",
                message=rep.message,
            )

        rec_rel = _write_stage_receipt(
            dataset_dir,
            run_id,
            "report",
            {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": run_id,
                "dataset_id": valid_ds,
                "step": "report",
                "status": "SUCCEEDED",
                "batch_id": rec_batch_id,
                "cutoff_utc": cutoff_iso,
                "committed_release_id": committed_rel,
                "committed_generation": committed_gen,
                "t27_passed": rep.t27_passed,
                "t28_passed": rep.t28_passed,
            },
        )
        return StageExecutionResult(
            ok=True,
            exit_code=EXIT_OK,
            dataset_id=valid_ds,
            run_id=run_id,
            step="report",
            status="SUCCEEDED",
            cutoff_utc=cutoff_iso,
            batch_id=rec_batch_id,
            receipt_rel_path=rec_rel,
            release_id=committed_rel,
            generation=committed_gen,
            reason_code=None,
            message=f"Rebuilt offline dashboard and review for committed release '{committed_rel}'.",
        )
    finally:
        lock.release()
