"""Logical schedule freshness, receipt-window validation, and replacement chain checks (T11, T25)."""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from travel_dwh.contracts import FEED_NAMES
from travel_dwh.identity import UTC
from travel_dwh.ingest.admission import AdmissionIssue, AdmissionResult
from travel_dwh.ingest.manifest import SealedBatch

LATE_MANIFEST_TOLERANCE = dt.timedelta(hours=2)
DAILY_STEP = dt.timedelta(days=1)

# Feed column representing the known event instant that must precede cutoff and receipt.
EVENT_TIME_COLUMN_BY_FEED: dict[str, str | None] = {
    "flights": None,  # Future scheduled flight_date_local is allowed.
    "customer_versions": "effective_from_utc",
    "promotions": None,  # Future promo windows allowed.
    "bookings": "booked_at_utc",
    "payments": "attempted_at_utc",
    "refunds": "resolved_at_utc",
    "booking_events": "occurred_at_utc",
}


@dataclass(frozen=True)
class FreshnessCheckResult:
    """Single freshness or replacement check result (PASS, WARN, or FAIL)."""

    check_id: str
    status: str  # PASS | WARN | FAIL
    severity: str  # ERROR | WARN
    reason_code: str | None
    feed: str | None
    batch_id: str
    message: str
    observed: Any = None
    expected: Any = None


@dataclass
class TimingValidationReport:
    """Complete logical freshness, replacement, and receipt-window evaluation."""

    batch_id: str
    checks: list[FreshnessCheckResult] = field(default_factory=list)
    row_issues: list[AdmissionIssue] = field(default_factory=list)
    late_business_events: int = 0

    @property
    def blocking_failures(self) -> list[FreshnessCheckResult]:
        return [c for c in self.checks if c.status == "FAIL"]

    @property
    def warnings(self) -> list[FreshnessCheckResult]:
        return [c for c in self.checks if c.status == "WARN"]

    @property
    def ok(self) -> bool:
        return len(self.blocking_failures) == 0 and len(self.row_issues) == 0


def _parse_utc(text: str) -> dt.datetime:
    if not text.endswith("Z"):
        raise ValueError(f"Expected UTC Z timestamp, got {text!r}")
    body = text[:-1]
    if "." in body:
        head, frac = body.split(".", 1)
        body = f"{head}.{frac.ljust(6, '0')}"
    return dt.datetime.fromisoformat(body).replace(tzinfo=UTC)


def validate_replacement_chain(
    *,
    incoming_batch: SealedBatch,
    accepted_batches: Sequence[SealedBatch],
    rejected_batches: Mapping[str, SealedBatch],
    accepted_replacements: Mapping[str, str] | None = None,
) -> list[FreshnessCheckResult]:
    """Validate replaces_batch_id rules (explicit failed replacement only; no cycles or accepted edits)."""
    batch_id = incoming_batch.batch_id
    replaces_id = incoming_batch.batch_manifest.get("replaces_batch_id")
    if replaces_id is None:
        return [
            FreshnessCheckResult(
                check_id="T04.replacement",
                status="PASS",
                severity="ERROR",
                reason_code=None,
                feed=None,
                batch_id=batch_id,
                message="Standard non-replacement batch delivery.",
            )
        ]

    results: list[FreshnessCheckResult] = []
    accepted_ids = {b.batch_id for b in accepted_batches}
    repl_map = dict(accepted_replacements or {})

    if replaces_id == batch_id:
        results.append(
            FreshnessCheckResult(
                check_id="T04.replacement",
                status="FAIL",
                severity="ERROR",
                reason_code="KEY_CONFLICT",
                feed=None,
                batch_id=batch_id,
                message=f"Batch '{batch_id}' cannot replace itself (replacement cycle).",
                observed=replaces_id,
                expected="distinct failed batch_id",
            )
        )
        return results

    if replaces_id in accepted_ids:
        results.append(
            FreshnessCheckResult(
                check_id="T04.replacement",
                status="FAIL",
                severity="ERROR",
                reason_code="KEY_CONFLICT",
                feed=None,
                batch_id=batch_id,
                message=f"Batch '{batch_id}' cannot replace already accepted batch '{replaces_id}'.",
                observed=replaces_id,
                expected="previously rejected batch_id",
            )
        )
        return results

    if replaces_id not in rejected_batches:
        results.append(
            FreshnessCheckResult(
                check_id="T25.replacement",
                status="FAIL",
                severity="ERROR",
                reason_code="FEED_MISSING",
                feed=None,
                batch_id=batch_id,
                message=f"Batch '{batch_id}' references unknown rejected batch '{replaces_id}'.",
                observed=replaces_id,
                expected=sorted(rejected_batches.keys()),
            )
        )
        return results

    if replaces_id in repl_map:
        results.append(
            FreshnessCheckResult(
                check_id="T04.replacement",
                status="FAIL",
                severity="ERROR",
                reason_code="KEY_CONFLICT",
                feed=None,
                batch_id=batch_id,
                message=(
                    f"Rejected batch '{replaces_id}' already has an accepted replacement "
                    f"'{repl_map[replaces_id]}'; at most one accepted successor allowed."
                ),
                observed=batch_id,
                expected="no prior accepted successor",
            )
        )
        return results

    # Detect cycles across rejected replacement links.
    seen = {batch_id}
    cursor: str | None = replaces_id
    while cursor is not None:
        if cursor in seen:
            results.append(
                FreshnessCheckResult(
                    check_id="T04.replacement",
                    status="FAIL",
                    severity="ERROR",
                    reason_code="KEY_CONFLICT",
                    feed=None,
                    batch_id=batch_id,
                    message=f"Replacement cycle detected involving '{cursor}'.",
                    observed=cursor,
                    expected="acyclic replacement chain",
                )
            )
            return results
        seen.add(cursor)
        prev_batch = rejected_batches.get(cursor)
        cursor = prev_batch.batch_manifest.get("replaces_batch_id") if prev_batch else None

    target_rejected = rejected_batches[replaces_id]
    if target_rejected.batch_manifest["cutoff_utc"] != incoming_batch.batch_manifest["cutoff_utc"]:
        results.append(
            FreshnessCheckResult(
                check_id="T25.replacement",
                status="FAIL",
                severity="ERROR",
                reason_code="FEED_MISSING",
                feed=None,
                batch_id=batch_id,
                message=(
                    f"Replacement batch '{batch_id}' cutoff ({incoming_batch.batch_manifest['cutoff_utc']}) "
                    f"does not match rejected '{replaces_id}' cutoff ({target_rejected.batch_manifest['cutoff_utc']})."
                ),
                observed=incoming_batch.batch_manifest["cutoff_utc"],
                expected=target_rejected.batch_manifest["cutoff_utc"],
            )
        )
        return results

    results.append(
        FreshnessCheckResult(
            check_id="T04.replacement",
            status="PASS",
            severity="ERROR",
            reason_code=None,
            feed=None,
            batch_id=batch_id,
            message=f"Validated explicit replacement '{batch_id}' -> rejected '{replaces_id}' at matching cutoff.",
        )
    )
    return results


def validate_batch_timing_and_freshness(
    *,
    incoming_batch: SealedBatch,
    admission_result: AdmissionResult,
    parent_cutoff_utc: dt.datetime | None,
    accepted_batches: Sequence[SealedBatch] = (),
    rejected_batches: Mapping[str, SealedBatch] | None = None,
    accepted_replacements: Mapping[str, str] | None = None,
    expected_step: dt.timedelta = DAILY_STEP,
) -> TimingValidationReport:
    """Validate logical schedule progression, manifest lateness (2h WARN), receipt windows, and event clocks.

    Never reads wall clock time; all comparisons use logical manifest timestamps.
    """
    batch_id = incoming_batch.batch_id
    batch_cutoff = _parse_utc(incoming_batch.batch_manifest["cutoff_utc"])
    report = TimingValidationReport(batch_id=batch_id)

    # 1) Replacement chain validation (if applicable).
    report.checks.extend(
        validate_replacement_chain(
            incoming_batch=incoming_batch,
            accepted_batches=accepted_batches,
            rejected_batches=rejected_batches or {},
            accepted_replacements=accepted_replacements,
        )
    )

    # 2) Logical cutoff progression check against parent cutoff (must advance exactly +1 day).
    if parent_cutoff_utc is not None:
        expected_cutoff = parent_cutoff_utc.astimezone(UTC) + expected_step
        if batch_cutoff != expected_cutoff:
            report.checks.append(
                FreshnessCheckResult(
                    check_id="T25.schedule_continuity",
                    status="FAIL",
                    severity="ERROR",
                    reason_code="FEED_MISSING",
                    feed=None,
                    batch_id=batch_id,
                    message=(
                        f"Logical cutoff gap or reversal for batch '{batch_id}': "
                        f"expected {expected_cutoff.isoformat()}, observed {batch_cutoff.isoformat()}."
                    ),
                    observed=batch_cutoff.isoformat(),
                    expected=expected_cutoff.isoformat(),
                )
            )
        else:
            report.checks.append(
                FreshnessCheckResult(
                    check_id="T25.schedule_continuity",
                    status="PASS",
                    severity="ERROR",
                    reason_code=None,
                    feed=None,
                    batch_id=batch_id,
                    message=f"Logical cutoff advanced contiguously by {expected_step} to {batch_cutoff.isoformat()}.",
                )
            )
    else:
        report.checks.append(
            FreshnessCheckResult(
                check_id="T25.schedule_continuity",
                status="PASS",
                severity="ERROR",
                reason_code=None,
                feed=None,
                batch_id=batch_id,
                message=f"Bootstrap batch '{batch_id}' establishes initial cutoff {batch_cutoff.isoformat()}.",
            )
        )

    # 3) All seven feed manifests present, matching cutoff, and checked for >2h manifest lateness.
    for feed in FEED_NAMES:
        fm = incoming_batch.feed_manifests.get(feed)
        if fm is None:
            report.checks.append(
                FreshnessCheckResult(
                    check_id=f"T25.feed_{feed}",
                    status="FAIL",
                    severity="ERROR",
                    reason_code="FEED_MISSING",
                    feed=feed,
                    batch_id=batch_id,
                    message=f"Missing mandatory feed manifest '{feed}' in batch '{batch_id}'.",
                )
            )
            continue

        feed_cutoff = _parse_utc(fm["cutoff_utc"])
        sched_ts = _parse_utc(fm["scheduled_at_utc"])
        deliv_ts = _parse_utc(fm["delivered_at_utc"])

        if feed_cutoff != batch_cutoff:
            report.checks.append(
                FreshnessCheckResult(
                    check_id=f"T25.feed_{feed}",
                    status="FAIL",
                    severity="ERROR",
                    reason_code="FEED_MISSING",
                    feed=feed,
                    batch_id=batch_id,
                    message=(
                        f"Feed '{feed}' cutoff ({feed_cutoff.isoformat()}) does not match "
                        f"batch cutoff ({batch_cutoff.isoformat()})."
                    ),
                    observed=feed_cutoff.isoformat(),
                    expected=batch_cutoff.isoformat(),
                )
            )
            continue

        lateness = deliv_ts - sched_ts
        if lateness > LATE_MANIFEST_TOLERANCE:
            report.checks.append(
                FreshnessCheckResult(
                    check_id=f"T25.feed_{feed}",
                    status="WARN",
                    severity="WARN",
                    reason_code="FEED_LATE",
                    feed=feed,
                    batch_id=batch_id,
                    message=(
                        f"Complete feed manifest '{feed}' delivered {int(lateness.total_seconds())}s "
                        f"after schedule (tolerance {int(LATE_MANIFEST_TOLERANCE.total_seconds())}s)."
                    ),
                    observed=int(lateness.total_seconds()),
                    expected=f"<= {int(LATE_MANIFEST_TOLERANCE.total_seconds())}s",
                )
            )
        else:
            report.checks.append(
                FreshnessCheckResult(
                    check_id=f"T25.feed_{feed}",
                    status="PASS",
                    severity="ERROR",
                    reason_code=None,
                    feed=feed,
                    batch_id=batch_id,
                    message=f"Feed '{feed}' manifest complete and within freshness tolerance (delay {int(lateness.total_seconds())}s).",
                )
            )

    # 4) Exclusive receipt window check for EVERY physical row in incoming_batch (including replays!).
    # Bootstrap: received_at < cutoff_utc
    # Delta:     parent_cutoff_utc <= received_at < cutoff_utc
    win_start = parent_cutoff_utc.astimezone(UTC) if parent_cutoff_utc is not None else None
    for disp in admission_result.dispositions:
        if disp.batch_id != batch_id:
            continue
        if disp.disposition == "QUARANTINED":
            # Already quarantined for T01/T04; do not double-count row disposition.
            continue
        rec_ts = disp.received_at_utc
        if rec_ts is None:
            continue
        rec_utc = rec_ts.astimezone(UTC)
        if rec_utc >= batch_cutoff:
            report.row_issues.append(
                AdmissionIssue(
                    check_id="T11",
                    reason_code="TIME_INVALID",
                    batch_id=batch_id,
                    feed=disp.feed,
                    source_file=disp.source_file,
                    source_row_number=disp.source_row_number,
                    business_key=disp.business_key_json,
                    message=(
                        f"Receipt timestamp {rec_utc.isoformat()} is at or after exclusive cutoff "
                        f"{batch_cutoff.isoformat()} (boundary receipt belongs to next batch)."
                    ),
                    observed=rec_utc.isoformat(),
                    expected=f"< {batch_cutoff.isoformat()}",
                )
            )
        elif win_start is not None and rec_utc < win_start:
            report.row_issues.append(
                AdmissionIssue(
                    check_id="T11",
                    reason_code="TIME_INVALID",
                    batch_id=batch_id,
                    feed=disp.feed,
                    source_file=disp.source_file,
                    source_row_number=disp.source_row_number,
                    business_key=disp.business_key_json,
                    message=(
                        f"Receipt timestamp {rec_utc.isoformat()} precedes delta window start "
                        f"{win_start.isoformat()}."
                    ),
                    observed=rec_utc.isoformat(),
                    expected=f">= {win_start.isoformat()}",
                )
            )

    # 5) Known event instant vs cutoff and receipt time for incoming ACCEPTED winners.
    for feed, winners in admission_result.winners_by_feed.items():
        event_col = EVENT_TIME_COLUMN_BY_FEED.get(feed)
        if event_col is None:
            continue
        for bkey_json, winner in winners.items():
            if winner.locator.batch_id != batch_id:
                continue
            ev_ts = winner.values[event_col]
            if not isinstance(ev_ts, dt.datetime):
                continue
            ev_utc = ev_ts.astimezone(UTC)
            rec_utc = winner.received_at_utc.astimezone(UTC)
            if ev_utc >= batch_cutoff:
                report.row_issues.append(
                    AdmissionIssue(
                        check_id="T11",
                        reason_code="TIME_INVALID",
                        batch_id=batch_id,
                        feed=feed,
                        source_file=winner.locator.source_file,
                        source_row_number=winner.locator.source_row_number,
                        business_key=bkey_json,
                        message=(
                            f"Known event time {event_col}={ev_utc.isoformat()} is not strictly "
                            f"before cutoff {batch_cutoff.isoformat()}."
                        ),
                        observed=ev_utc.isoformat(),
                        expected=f"< {batch_cutoff.isoformat()}",
                    )
                )
            elif rec_utc < ev_utc:
                report.row_issues.append(
                    AdmissionIssue(
                        check_id="T11",
                        reason_code="TIME_INVALID",
                        batch_id=batch_id,
                        feed=feed,
                        source_file=winner.locator.source_file,
                        source_row_number=winner.locator.source_row_number,
                        business_key=bkey_json,
                        message=(
                            f"Logical receipt {rec_utc.isoformat()} precedes known event time "
                            f"{event_col}={ev_utc.isoformat()}."
                        ),
                        observed=rec_utc.isoformat(),
                        expected=f">= {ev_utc.isoformat()}",
                    )
                )
            elif win_start is not None and ev_utc < win_start:
                # Valid late business event (event predates prior cutoff, received in new window).
                report.late_business_events += 1

    if report.row_issues:
        report.checks.append(
            FreshnessCheckResult(
                check_id="T11.receipt_and_event_clock",
                status="FAIL",
                severity="ERROR",
                reason_code="TIME_INVALID",
                feed=None,
                batch_id=batch_id,
                message=f"Detected {len(report.row_issues)} row timing violation(s) in batch '{batch_id}'.",
                observed=len(report.row_issues),
                expected=0,
            )
        )
    else:
        report.checks.append(
            FreshnessCheckResult(
                check_id="T11.receipt_and_event_clock",
                status="PASS",
                severity="ERROR",
                reason_code=None,
                feed=None,
                batch_id=batch_id,
                message=(
                    f"All physical rows within exclusive receipt window; "
                    f"{report.late_business_events} valid late business event(s) identified."
                ),
            )
        )

    return report
