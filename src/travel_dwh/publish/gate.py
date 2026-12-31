"""Release candidate gate evaluation and renderer interface enforcement (docs/test-matrix.md)."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from travel_dwh.batch.dbt import DbtInvocationResult
from travel_dwh.checks.reconcile import ReconciliationReport
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, format_utc_timestamp
from travel_dwh.ingest.admission import AdmissionResult
from travel_dwh.ingest.freshness import TimingValidationReport

REQUIRED_CANDIDATE_CHECK_GROUPS: tuple[str, ...] = (
    "T01.admission_schema",
    "T04.admission_conflicts",
    "T17.row_accounting",
    "T11.timing_and_receipts",
    "T25.freshness_inventory",
    "dbt.parse",
    "dbt.build",
    "T16.raw_reconciliation",
    "T27.dashboard_payload",
    "T28.artifact_hygiene",
)


@dataclass(frozen=True)
class RenderOutput:
    """Result returned by a dashboard renderer bound into the publication boundary."""

    html_bytes: bytes
    payload_digest: str
    t27_passed: bool
    t28_passed: bool
    t27_detail: str
    t28_detail: str
    extra_checks: tuple[dict[str, Any], ...] = ()


RendererCallable = Callable[[Path, Mapping[str, Any]], RenderOutput]


@dataclass
class GateEvaluation:
    """Complete release candidate gate evaluation with control-compliant check_result records."""

    passed: bool
    primary_reason_code: str | None
    primary_check_id: str | None
    check_records: list[dict[str, Any]] = field(default_factory=list)
    render_output: RenderOutput | None = None
    blocking_checks: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[dict[str, Any]] = field(default_factory=list)


def make_check_record(
    *,
    run_id: str,
    check_id: str,
    dataset_id: str,
    status: str,
    severity: str,
    observed: Any,
    expected: Any,
    batch_id: str | None = None,
    release_id: str | None = None,
    population: int | None = None,
    failures: int | None = None,
    threshold: int | None = 0,
    reason_code: str | None = None,
    evidence_path: str | None = None,
) -> dict[str, Any]:
    """Construct and schema-validate a single check_result control record."""
    if status != "PASS" and not reason_code:
        raise ValueError(f"Non-PASS check '{check_id}' requires an explicit reason_code.")
    rec: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION_V1,
        "run_id": run_id,
        "check_id": check_id,
        "dataset_id": dataset_id,
        "batch_id": batch_id,
        "release_id": release_id,
        "status": status,
        "severity": severity,
        "population": population,
        "failures": failures,
        "threshold": threshold,
        "reason_code": reason_code,
        "evidence_path": evidence_path,
        "checked_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
        "observed": observed,
        "expected": expected,
    }
    errs = validate_control_record("check_result", rec)
    assert errs == [], f"Invalid check_result record for {check_id}: {errs}"
    return rec


def _infer_dbt_failure_reason(dbt_build: DbtInvocationResult) -> tuple[str, str]:
    """Map failing dbt singular/generic tests to stable T-check ID and reason_code."""
    mapping = [
        ("test_t10_over_refund_cap", ("T10", "OVER_REFUND")),
        ("test_t09_refund_validity_rules", ("T09", "REFUND_INVALID")),
        ("test_t08_payment_capture_rules", ("T08", "CAPTURE_INVALID")),
        ("test_t07_booking_price_rules", ("T07", "PRICE_INVALID")),
        ("test_t06_booking_event_state_machine", ("T06", "INVALID_STATE")),
        ("test_t11_transaction_time_order", ("T11", "TIME_INVALID")),
        ("test_t12_", ("T12", "HISTORY_INVALID")),
        ("test_t13_", ("T13", "PROMO_INVALID")),
        ("test_t14_", ("T14", "FLIGHT_INVALID")),
        ("test_t15_", ("T15", "FLIGHT_GRAIN")),
        ("test_t16_", ("T16", "TOTAL_MISMATCH")),
        ("test_t02_", ("T02", "KEY_INVALID")),
        ("relationships_", ("T05", "ORPHAN")),
        ("unique_", ("T02", "KEY_INVALID")),
        ("not_null_", ("T02", "KEY_INVALID")),
    ]
    for node in dbt_build.failed_nodes:
        for needle, result in mapping:
            if needle in node:
                return result
    return ("dbt.build", "DBT_BUILD_FAILED")


def evaluate_release_gate(
    *,
    run_id: str,
    dataset_id: str,
    batch_id: str | None,
    candidate_db: Path,
    admission: AdmissionResult,
    timing: TimingValidationReport,
    dbt_parse: DbtInvocationResult | None,
    dbt_build: DbtInvocationResult | None,
    reconciliation: ReconciliationReport | None,
    renderer: RendererCallable | None,
    render_context: Mapping[str, Any],
    evidence_prefix: str = "evidence",
) -> GateEvaluation:
    """Evaluate all required candidate gates; enforce zero unexpected skips and mandatory renderer."""
    records: list[dict[str, Any]] = []

    # 1) Admission schema (T01), conflicts (T04), and row balance (T17).
    t01_issues = [i for i in admission.issues if i.check_id == "T01"]
    t04_issues = [i for i in admission.issues if i.check_id == "T04"]
    total_phys = sum(a.physical_rows for a in admission.accounting.values())
    unbalanced = [k for k, a in admission.accounting.items() if not a.balanced]

    records.append(
        make_check_record(
            run_id=run_id,
            check_id="T01.admission_schema",
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="PASS" if not t01_issues else "FAIL",
            severity="ERROR",
            population=total_phys,
            failures=len(t01_issues),
            reason_code=None if not t01_issues else "SCHEMA_INVALID",
            evidence_path=f"{evidence_prefix}/checks.json",
            observed={"schema_errors": len(t01_issues)},
            expected={"schema_errors": 0},
        )
    )
    records.append(
        make_check_record(
            run_id=run_id,
            check_id="T04.admission_conflicts",
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="PASS" if not t04_issues else "FAIL",
            severity="ERROR",
            population=total_phys,
            failures=len(t04_issues),
            reason_code=None if not t04_issues else "KEY_CONFLICT",
            evidence_path=f"{evidence_prefix}/checks.json",
            observed={"conflicts": len(t04_issues)},
            expected={"conflicts": 0},
        )
    )
    records.append(
        make_check_record(
            run_id=run_id,
            check_id="T17.row_accounting",
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="PASS" if not unbalanced else "FAIL",
            severity="ERROR",
            population=len(admission.accounting),
            failures=len(unbalanced),
            reason_code=None if not unbalanced else "ROW_IMBALANCE",
            evidence_path=f"{evidence_prefix}/checks.json",
            observed={"unbalanced_feeds": [f"{b}/{f}" for b, f in unbalanced]},
            expected={"unbalanced_feeds": []},
        )
    )

    # 2) Timing (T11) and freshness (T25 - WARN allowed only for FEED_LATE).
    records.append(
        make_check_record(
            run_id=run_id,
            check_id="T11.timing_and_receipts",
            dataset_id=dataset_id,
            batch_id=batch_id,
            status="PASS" if not timing.row_issues else "FAIL",
            severity="ERROR",
            population=total_phys,
            failures=len(timing.row_issues),
            reason_code=None if not timing.row_issues else "TIME_INVALID",
            evidence_path=f"{evidence_prefix}/checks.json",
            observed={"row_timing_errors": len(timing.row_issues), "late_events": timing.late_business_events},
            expected={"row_timing_errors": 0},
        )
    )
    t25_fails = [c for c in timing.blocking_failures if c.check_id.startswith("T25") or c.check_id.startswith("T04")]
    t25_warns = [c for c in timing.warnings if c.reason_code == "FEED_LATE"]
    if t25_fails:
        t25_status = "FAIL"
        t25_sev = "ERROR"
        t25_reason = t25_fails[0].reason_code or "FEED_MISSING"
    elif t25_warns:
        t25_status = "WARN"
        t25_sev = "WARN"
        t25_reason = "FEED_LATE"
    else:
        t25_status = "PASS"
        t25_sev = "ERROR"
        t25_reason = None

    records.append(
        make_check_record(
            run_id=run_id,
            check_id="T25.freshness_inventory",
            dataset_id=dataset_id,
            batch_id=batch_id,
            status=t25_status,
            severity=t25_sev,
            population=len(timing.checks),
            failures=len(t25_fails),
            reason_code=t25_reason,
            evidence_path=f"{evidence_prefix}/checks.json",
            observed={"failures": len(t25_fails), "late_warnings": len(t25_warns)},
            expected={"failures": 0},
        )
    )

    # 3) dbt parse and dbt build (no failed or skipped required nodes).
    if dbt_parse is None:
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="dbt.parse",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="NOT_RUN",
                severity="ERROR",
                reason_code="GATE_MISSING",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"ran": False},
                expected={"returncode": 0},
            )
        )
    else:
        parse_ok = dbt_parse.returncode == 0
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="dbt.parse",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="PASS" if parse_ok else "FAIL",
                severity="ERROR",
                population=1,
                failures=0 if parse_ok else 1,
                reason_code=None if parse_ok else "DBT_PARSE_FAILED",
                evidence_path=f"{evidence_prefix}/dbt/01_parse/manifest.json",
                observed={"returncode": dbt_parse.returncode},
                expected={"returncode": 0},
            )
        )

    if dbt_build is None:
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="dbt.build",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="NOT_RUN",
                severity="ERROR",
                reason_code="GATE_MISSING",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"ran": False},
                expected={"returncode": 0, "skipped": 0},
            )
        )
    else:
        build_ok = (
            dbt_build.returncode == 0
            and len(dbt_build.failed_nodes) == 0
            and len(dbt_build.skipped_nodes) == 0
        )
        fail_check_id, fail_reason = _infer_dbt_failure_reason(dbt_build)
        if not build_ok and len(dbt_build.failed_nodes) == 0 and len(dbt_build.skipped_nodes) > 0:
            fail_reason = "UNEXPECTED_SKIPPED_NODE"
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="dbt.build",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="PASS" if build_ok else "FAIL",
                severity="ERROR",
                population=len(dbt_build.node_statuses),
                failures=len(dbt_build.failed_nodes) + len(dbt_build.skipped_nodes),
                reason_code=None if build_ok else fail_reason,
                evidence_path=f"{evidence_prefix}/dbt/02_build/run_results.json",
                observed={
                    "returncode": dbt_build.returncode,
                    "failed_nodes": list(dbt_build.failed_nodes),
                    "skipped_nodes": list(dbt_build.skipped_nodes),
                    "inferred_check": fail_check_id if not build_ok else None,
                },
                expected={"returncode": 0, "failed_nodes": [], "skipped_nodes": []},
            )
        )

    # 4) Independent raw reconciliation (T16).
    if reconciliation is None:
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T16.raw_reconciliation",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="NOT_RUN",
                severity="ERROR",
                reason_code="GATE_MISSING",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"ran": False},
                expected={"ok": True},
            )
        )
    else:
        rec_reason: str | None = None
        if not reconciliation.ok:
            if reconciliation.oracle_findings:
                rec_reason = reconciliation.oracle_findings[0].reason_code
            else:
                rec_reason = "TOTAL_MISMATCH"
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T16.raw_reconciliation",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="PASS" if reconciliation.ok else "FAIL",
                severity="ERROR",
                population=19,
                failures=len(reconciliation.discrepancies) + len(reconciliation.oracle_findings),
                reason_code=rec_reason,
                evidence_path=f"{evidence_prefix}/reconciliation.json",
                observed={
                    "discrepancies": len(reconciliation.discrepancies),
                    "oracle_findings": [
                        {"check_id": f.check_id, "reason_code": f.reason_code, "key": f.key}
                        for f in reconciliation.oracle_findings[:10]
                    ],
                    "totals": reconciliation.totals,
                },
                expected={"discrepancies": 0, "oracle_findings": []},
            )
        )

    # 5) Mandatory renderer + T27/T28 checks. Production publication MUST block if renderer is absent.
    render_output: RenderOutput | None = None
    preliminary_ok = all(
        r["status"] == "PASS" or (r["status"] == "WARN" and r["check_id"].startswith("T25"))
        for r in records
    )
    if renderer is None:
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T27.dashboard_payload",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="NOT_RUN",
                severity="ERROR",
                reason_code="RENDERER_UNAVAILABLE",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"renderer_bound": False},
                expected={"renderer_bound": True},
            )
        )
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T28.artifact_hygiene",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="NOT_RUN",
                severity="ERROR",
                reason_code="RENDERER_UNAVAILABLE",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"renderer_bound": False},
                expected={"renderer_bound": True},
            )
        )
    elif not preliminary_ok:
        # Upstream business/build gate already failed -> T27/T28 explicitly SKIPPED with root cause!
        upstream_reason = next(
            (r["reason_code"] for r in records if r["status"] in {"FAIL", "NOT_RUN"}),
            "UPSTREAM_FAILED",
        )
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T27.dashboard_payload",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="SKIPPED",
                severity="ERROR",
                reason_code=upstream_reason,
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"skipped_due_to": upstream_reason},
                expected={"t27_passed": True},
            )
        )
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T28.artifact_hygiene",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="SKIPPED",
                severity="ERROR",
                reason_code=upstream_reason,
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"skipped_due_to": upstream_reason},
                expected={"t28_passed": True},
            )
        )
    else:
        render_output = renderer(candidate_db, render_context)
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T27.dashboard_payload",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="PASS" if render_output.t27_passed else "FAIL",
                severity="ERROR",
                population=1,
                failures=0 if render_output.t27_passed else 1,
                reason_code=None if render_output.t27_passed else "DASHBOARD_MISMATCH",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"detail": render_output.t27_detail, "payload_digest": render_output.payload_digest},
                expected={"t27_passed": True},
            )
        )
        records.append(
            make_check_record(
                run_id=run_id,
                check_id="T28.artifact_hygiene",
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="PASS" if render_output.t28_passed else "FAIL",
                severity="ERROR",
                population=1,
                failures=0 if render_output.t28_passed else 1,
                reason_code=None if render_output.t28_passed else "UNSAFE_ARTIFACT",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"detail": render_output.t28_detail},
                expected={"t28_passed": True},
            )
        )
        records.extend(render_output.extra_checks)

    # Verify all required gate IDs are present and enforce pass policy.
    present_ids = {r["check_id"] for r in records}
    missing = [cid for cid in REQUIRED_CANDIDATE_CHECK_GROUPS if cid not in present_ids]
    for cid in missing:
        records.append(
            make_check_record(
                run_id=run_id,
                check_id=cid,
                dataset_id=dataset_id,
                batch_id=batch_id,
                status="NOT_RUN",
                severity="ERROR",
                reason_code="GATE_MISSING",
                evidence_path=f"{evidence_prefix}/checks.json",
                observed={"missing": True},
                expected={"present": True},
            )
        )

    blocking: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    for r in records:
        if r["status"] == "PASS":
            continue
        if r["status"] == "WARN" and r["check_id"].startswith("T25") and r["reason_code"] == "FEED_LATE":
            warnings.append(r)
        else:
            blocking.append(r)

    primary_reason: str | None = None
    primary_check: str | None = None
    if blocking:
        # Prefer explicit FAIL over downstream SKIPPED/NOT_RUN so root cause (e.g. T10 OVER_REFUND) surfaces first.
        explicit_fails = [b for b in blocking if b["status"] == "FAIL"]
        chosen = explicit_fails[0] if explicit_fails else blocking[0]
        primary_reason = chosen["reason_code"]
        inferred = (chosen.get("observed") or {}).get("inferred_check") if isinstance(chosen.get("observed"), dict) else None
        primary_check = inferred or chosen["check_id"]

    return GateEvaluation(
        passed=len(blocking) == 0,
        primary_reason_code=primary_reason,
        primary_check_id=primary_check,
        check_records=records,
        render_output=render_output,
        blocking_checks=blocking,
        warnings=warnings,
    )
