"""Controlled equivalent workload benchmark harness (Q1 Serving, Q2 Refresh, Q3 Files) per docs/benchmark.md."""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import os
import platform
import shutil
import statistics
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.batch.context import compute_transform_hash, detect_git_revision
from travel_dwh.batch.dbt import (
    generate_run_profile,
    invoke_dbt,
    prepare_candidate_db,
)
from travel_dwh.batch.impact import compute_delta_impact_plan
from travel_dwh.checks.parity import compute_business_digest
from travel_dwh.config import (
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    RuntimeSettings,
)
from travel_dwh.identity import UTC, canonical_json_bytes, format_utc_timestamp
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import seal_batch_delivery
from travel_dwh.ingest.manifest import (
    SealedBatch,
    atomic_write_json,
    build_identity_document,
)
from travel_dwh.sources.preflight import (
    check_scale_preflight,
    probe_available_ram_mib,
    probe_peak_rss_mib,
)
from travel_dwh.sources.synthetic import (
    GENERATOR_VERSION,
    compute_synthetic_base_digest,
    generate_commercial_deliveries,
    resolve_sim_parameters,
)

ALL_PAIRS: tuple[str, ...] = ("Q1", "Q2", "Q3")


class BenchmarkProtocolError(RuntimeError):
    """Raised when a benchmark violates equivalence, predicate matching, or non-no-op controls."""

    def __init__(self, reason_code: str, message: str) -> None:
        self.reason_code = reason_code
        super().__init__(message)


@dataclass(frozen=True)
class TrialRecord:
    """Single measured or discarded warm-up trial row written to trials.csv."""

    pair: str
    variant: str  # baseline | candidate
    repetition: int  # 0 = warm-up discarded, 1..N = measured
    order: str  # WARMUP | AB | BA
    duration_ms: float
    dbt_duration_ms: float | None
    rows: int
    digest: str
    peak_bytes: int | None
    spill_bytes: int
    status: str  # WARMUP_DISCARDED | PASS | FAIL


@dataclass
class PairSummary:
    """Aggregated statistics for one equivalent workload pair."""

    pair: str
    window_start: str | None
    window_end: str | None
    valid: bool
    complete: bool
    parity_ok: bool
    reason_code: str | None
    baseline_median_ms: float | None = None
    baseline_min_ms: float | None = None
    baseline_max_ms: float | None = None
    candidate_median_ms: float | None = None
    candidate_min_ms: float | None = None
    candidate_max_ms: float | None = None
    speedup_ratio: float | None = None
    baseline_dbt_median_ms: float | None = None
    candidate_dbt_median_ms: float | None = None
    rows: int = 0
    digest: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "pair": self.pair,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "valid": self.valid,
            "complete": self.complete,
            "parity_ok": self.parity_ok,
            "reason_code": self.reason_code,
            "baseline_median_ms": self.baseline_median_ms,
            "baseline_min_ms": self.baseline_min_ms,
            "baseline_max_ms": self.baseline_max_ms,
            "candidate_median_ms": self.candidate_median_ms,
            "candidate_min_ms": self.candidate_min_ms,
            "candidate_max_ms": self.candidate_max_ms,
            "speedup_ratio": self.speedup_ratio,
            "baseline_dbt_median_ms": self.baseline_dbt_median_ms,
            "candidate_dbt_median_ms": self.candidate_dbt_median_ms,
            "rows": self.rows,
            "digest": self.digest,
            "extra": self.extra,
        }


@dataclass
class BenchmarkRunResult:
    """Complete result bundle persisted under var/benchmarks/<run_id>/ and latest/."""

    run_id: str
    ok: bool
    complete: bool
    exit_code: int
    preset: str
    seed: int
    output_dir: Path
    latest_dir: Path
    pairs: dict[str, PairSummary]
    trials: list[TrialRecord]
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "ok": self.ok,
            "complete": self.complete,
            "exit_code": self.exit_code,
            "preset": self.preset,
            "seed": self.seed,
            "output_dir": str(self.output_dir),
            "latest_dir": str(self.latest_dir),
            "pairs": {k: v.to_dict() for k, v in self.pairs.items()},
            "trial_count": len(self.trials),
            "message": self.message,
        }


def verify_predicate_equivalence(
    *,
    pair: str,
    baseline_window: tuple[str, str],
    candidate_window: tuple[str, str],
) -> None:
    """Reject benchmark arms whose predicate date ranges diverge."""
    if baseline_window != candidate_window:
        raise BenchmarkProtocolError(
            "PREDICATE_MISMATCH",
            f"{pair} predicate mismatch: baseline window {baseline_window} != candidate window {candidate_window}.",
        )


def verify_arm_parity(
    *,
    pair: str,
    baseline_rows: int,
    baseline_digest: str,
    candidate_rows: int,
    candidate_digest: str,
) -> None:
    """Reject any speedup claim when baseline and candidate outputs differ in row count or canonical digest."""
    if baseline_rows != candidate_rows or baseline_digest != candidate_digest:
        raise BenchmarkProtocolError(
            "PARITY_MISMATCH",
            f"{pair} output parity failed: baseline=(rows={baseline_rows}, digest={baseline_digest[:12]}) "
            f"!= candidate=(rows={candidate_rows}, digest={candidate_digest[:12]}).",
        )


def verify_q2_state_not_noop(
    *,
    active_a_digest: str,
    full_b_digest: str,
    changed_keys: int,
) -> None:
    """Reject a Q2 trial if pending B produces no delta or duplicates active A (no-op trial is invalid)."""
    if changed_keys <= 0 or active_a_digest == full_b_digest:
        raise BenchmarkProtocolError(
            "NO_OP_TRIAL",
            f"Q2 trial invalid (no-op detected): changed_keys={changed_keys}, "
            f"active_a_digest==full_b_digest={active_a_digest == full_b_digest}.",
        )


def _hash_result_rows(rows: Sequence[tuple[Any, ...]]) -> str:
    hasher = hashlib.sha256()
    for row in rows:
        norm = [v.astimezone(UTC) if isinstance(v, dt.datetime) else v for v in row]
        hasher.update(canonical_json_bytes(norm, allow_float=False))
        hasher.update(b"\n")
    return hasher.hexdigest()


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def _timed_duckdb_query(
    *,
    db_path: Path | None,
    sql: str,
    settings: RuntimeSettings,
    spill_dir: Path,
) -> tuple[float, int, str, int]:
    """Execute one SQL query on a fresh independent DuckDB connection and time strictly through fetchall()."""
    spill_dir.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path) if db_path is not None else ":memory:", read_only=(db_path is not None))
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")
        conn.execute(f"SET temp_directory = '{spill_dir.resolve().as_posix()}'")

        t0 = time.perf_counter_ns()
        rows = conn.execute(sql).fetchall()
        t1 = time.perf_counter_ns()

        spill_bytes = _dir_size_bytes(spill_dir)
    finally:
        conn.close()

    # Hash outside the query wall timer!
    digest = _hash_result_rows(rows)
    return (t1 - t0) / 1_000_000.0, len(rows), digest, spill_bytes


def _capture_explain_analyze(
    *,
    db_path: Path | None,
    sql: str,
    settings: RuntimeSettings,
) -> str:
    """Capture EXPLAIN ANALYZE on an independent disposable connection outside all timing loops."""
    conn = duckdb.connect(str(db_path) if db_path is not None else ":memory:", read_only=(db_path is not None))
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")
        rows = conn.execute(f"EXPLAIN ANALYZE {sql}").fetchall()
        return "\n".join(str(r[-1]) for r in rows)
    finally:
        conn.close()


def _load_benchmark_sql(repo_root: Path, filename: str) -> str:
    path = repo_root / "warehouse" / "analyses" / "benchmark" / filename
    return path.read_text(encoding="utf-8")


def _build_q3_parquet_layouts(
    *,
    warehouse_b_db: Path,
    layout_root: Path,
    settings: RuntimeSettings,
) -> dict[str, Any]:
    """Export identical signed cashflow movements to unpartitioned and day-partitioned Parquet (ZSTD)."""
    unpart_dir = layout_root / "unpartitioned"
    part_dir = layout_root / "partitioned"
    if unpart_dir.exists():
        shutil.rmtree(unpart_dir)
    if part_dir.exists():
        shutil.rmtree(part_dir)
    unpart_dir.mkdir(parents=True, exist_ok=True)
    part_dir.mkdir(parents=True, exist_ok=True)

    movement_sql = """
        WITH movements AS (
            SELECT
                attempt_date_utc AS transaction_date_utc,
                method,
                CAST(captured_cents AS BIGINT) AS capture_cents,
                CAST(0 AS BIGINT) AS refund_cents,
                CAST(0 AS BIGINT) AS successful_refund_count,
                CAST(0 AS BIGINT) AS resolution_seconds
            FROM src.facts.fact_payments
            WHERE status = 'SUCCEEDED'
            UNION ALL
            SELECT
                r.resolution_date_utc AS transaction_date_utc,
                p.method,
                CAST(0 AS BIGINT) AS capture_cents,
                CAST(r.effective_refund_cents AS BIGINT) AS refund_cents,
                CAST(1 AS BIGINT) AS successful_refund_count,
                CAST(r.resolution_seconds AS BIGINT) AS resolution_seconds
            FROM src.facts.fact_refunds r
            JOIN src.facts.fact_payments p ON r.payment_id = p.payment_id
            WHERE r.status = 'SUCCEEDED'
        )
        SELECT * FROM movements ORDER BY transaction_date_utc, method
    """

    conn = duckdb.connect(":memory:")
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")
        conn.execute(f"ATTACH '{warehouse_b_db.resolve().as_posix()}' AS src (READ_ONLY)")

        # Materialize movement rows into memory/temp table, split unpartitioned across 8 hash buckets
        # (so baseline genuinely opens multiple unpartitioned files containing all days!)
        conn.execute(f"CREATE TABLE movements AS {movement_sql}")
        total_rows = int(conn.execute("SELECT COUNT(*) FROM movements").fetchone()[0])
        min_day, max_day = conn.execute(
            "SELECT CAST(MIN(transaction_date_utc) AS VARCHAR), CAST(MAX(transaction_date_utc) AS VARCHAR) FROM movements"
        ).fetchone()
        distinct_days = [
            str(r[0])
            for r in conn.execute(
                "SELECT DISTINCT CAST(transaction_date_utc AS VARCHAR) AS d FROM movements ORDER BY d"
            ).fetchall()
        ]
        # Deterministic nonempty 7-day window starting at earliest movement day!
        win_start = distinct_days[0]
        win_end = distinct_days[min(6, len(distinct_days) - 1)]

        # Unpartitioned: 4 equal interleaved shard files (every file spans full date range so baseline must scan all files)
        for shard in range(4):
            shard_file = (unpart_dir / f"part_{shard:02d}.parquet").resolve().as_posix()
            conn.execute(
                f"""
                COPY (
                    SELECT transaction_date_utc, method, capture_cents, refund_cents,
                           successful_refund_count, resolution_seconds
                    FROM (
                        SELECT *, ROW_NUMBER() OVER () AS _rn FROM movements
                    )
                    WHERE (_rn % 4) = {shard}
                ) TO '{shard_file}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )

        # Partitioned: Hive directory layout by transaction_date_utc (same ZSTD compression & schema!)
        for day_str in distinct_days:
            day_dir = part_dir / f"transaction_date_utc={day_str}"
            day_dir.mkdir(parents=True, exist_ok=True)
            day_file = (day_dir / "data.parquet").resolve().as_posix()
            conn.execute(
                f"""
                COPY (
                    SELECT method, capture_cents, refund_cents,
                           successful_refund_count, resolution_seconds
                    FROM movements
                    WHERE CAST(transaction_date_utc AS VARCHAR) = '{day_str}'
                ) TO '{day_file}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )
    finally:
        conn.close()

    unpart_files = sorted(unpart_dir.glob("*.parquet"))
    part_files = sorted(part_dir.rglob("*.parquet"))
    selected_part_files = [
        p
        for p in part_files
        if win_start <= p.parent.name.split("=", 1)[-1] <= win_end
    ]
    return {
        "unpartitioned_glob": (unpart_dir / "*.parquet").resolve().as_posix(),
        "partitioned_glob": (part_dir / "transaction_date_utc=*" / "*.parquet").resolve().as_posix(),
        "window_start": win_start,
        "window_end": win_end,
        "calendar_min_day": str(min_day),
        "calendar_max_day": str(max_day),
        "total_movement_rows": total_rows,
        "distinct_days": len(distinct_days),
        "unpartitioned_file_count": len(unpart_files),
        "unpartitioned_bytes": sum(f.stat().st_size for f in unpart_files),
        "partitioned_total_file_count": len(part_files),
        "partitioned_selected_file_count": len(selected_part_files),
        "partitioned_selected_bytes": sum(f.stat().st_size for f in selected_part_files),
    }


def _summarize_pair(
    *,
    pair: str,
    window_start: str | None,
    window_end: str | None,
    trials: Sequence[TrialRecord],
    min_measured: int = 3,
    extra: dict[str, Any] | None = None,
) -> PairSummary:
    base_ok = [t for t in trials if t.pair == pair and t.variant == "baseline" and t.status == "PASS"]
    cand_ok = [t for t in trials if t.pair == pair and t.variant == "candidate" and t.status == "PASS"]
    complete = len(base_ok) >= min_measured and len(cand_ok) >= min_measured

    if not base_ok or not cand_ok:
        return PairSummary(
            pair=pair,
            window_start=window_start,
            window_end=window_end,
            valid=False,
            complete=False,
            parity_ok=False,
            reason_code="INCOMPLETE_TRIALS",
            extra=dict(extra or {}),
        )

    base_durs = [t.duration_ms for t in base_ok]
    cand_durs = [t.duration_ms for t in cand_ok]
    base_med = round(statistics.median(base_durs), 3)
    cand_med = round(statistics.median(cand_durs), 3)
    ratio = round(base_med / cand_med, 4) if cand_med > 0 else None

    base_dbt = [t.dbt_duration_ms for t in base_ok if t.dbt_duration_ms is not None]
    cand_dbt = [t.dbt_duration_ms for t in cand_ok if t.dbt_duration_ms is not None]

    # Verify all measured trials agree on digest and row count
    digests = {t.digest for t in (*base_ok, *cand_ok)}
    row_counts = {t.rows for t in (*base_ok, *cand_ok)}
    parity_ok = len(digests) == 1 and len(row_counts) == 1

    return PairSummary(
        pair=pair,
        window_start=window_start,
        window_end=window_end,
        valid=parity_ok,
        complete=complete and parity_ok,
        parity_ok=parity_ok,
        reason_code=None if (complete and parity_ok) else ("PARITY_MISMATCH" if not parity_ok else "INCOMPLETE_TRIALS"),
        baseline_median_ms=base_med,
        baseline_min_ms=round(min(base_durs), 3),
        baseline_max_ms=round(max(base_durs), 3),
        candidate_median_ms=cand_med,
        candidate_min_ms=round(min(cand_durs), 3),
        candidate_max_ms=round(max(cand_durs), 3),
        speedup_ratio=ratio if parity_ok else None,
        baseline_dbt_median_ms=round(statistics.median(base_dbt), 3) if base_dbt else None,
        candidate_dbt_median_ms=round(statistics.median(cand_dbt), 3) if cand_dbt else None,
        rows=next(iter(row_counts)) if len(row_counts) == 1 else -1,
        digest=next(iter(digests)) if len(digests) == 1 else "",
        extra=dict(extra or {}),
    )


def _run_q2_arm(
    *,
    arm: str,  # "baseline" (fresh full build) | "candidate" (copy parent A + incremental B)
    trial_dir: Path,
    ref_a_db: Path,
    sealed_a: SealedBatch,
    sealed_b: SealedBatch,
    dispositions_ab: Any,
    settings: RuntimeSettings,
    mart_strategy: str,
    cutoff_b_iso: str,
    cal_start: str,
    cal_end: str,
    admission_ab: Any,
) -> tuple[float, float, int, str, int]:
    """Run one Q2 build arm inside a fresh disposable directory, returning (total_ms, dbt_ms, rows, digest, spill_bytes)."""
    if trial_dir.exists():
        shutil.rmtree(trial_dir)
    trial_dir.mkdir(parents=True, exist_ok=True)
    spill_dir = trial_dir / "spill"
    spill_dir.mkdir(parents=True, exist_ok=True)

    t_total_0 = time.perf_counter_ns()
    if arm == "baseline":
        cand_db, _ = prepare_candidate_db(
            run_dir=trial_dir,
            sealed_batches=[sealed_a, sealed_b],
            dispositions=dispositions_ab,
            settings=settings,
        )
        profiles_path = generate_run_profile(run_dir=trial_dir, candidate_db=cand_db, settings=settings)
        dbt_vars = {
            "cutoff_utc": cutoff_b_iso,
            "dataset_mode": "synthetic",
            "incremental_mode": False,
            "mart_strategy": "p0_full",
            "calendar_start": cal_start,
            "calendar_end": cal_end,
        }
        t_dbt_0 = time.perf_counter_ns()
        res = invoke_dbt(
            subcommand=["build"],
            invocation_name="q2_baseline_full",
            run_dir=trial_dir,
            profiles_dir=profiles_path.parent,
            settings=settings,
            dbt_vars=dbt_vars,
            full_refresh=True,
        )
        t_dbt_1 = time.perf_counter_ns()
    else:
        plan = compute_delta_impact_plan(
            run_id=trial_dir.name,
            parent_db=ref_a_db,
            admission=admission_ab,
            delta_batch_ids=[sealed_b.batch_id],
        )
        cand_db, _ = prepare_candidate_db(
            run_dir=trial_dir,
            sealed_batches=[sealed_a, sealed_b],
            dispositions=dispositions_ab,
            settings=settings,
            parent_release_db=ref_a_db,
            append_batches_only=[sealed_b],
            impact_rows=plan.rows,
        )
        profiles_path = generate_run_profile(run_dir=trial_dir, candidate_db=cand_db, settings=settings)
        dbt_vars = {
            "cutoff_utc": cutoff_b_iso,
            "dataset_mode": "synthetic",
            "incremental_mode": True,
            "mart_strategy": mart_strategy,
            "calendar_start": cal_start,
            "calendar_end": cal_end,
        }
        t_dbt_0 = time.perf_counter_ns()
        res = invoke_dbt(
            subcommand=["build"],
            invocation_name="q2_candidate_inc",
            run_dir=trial_dir,
            profiles_dir=profiles_path.parent,
            settings=settings,
            dbt_vars=dbt_vars,
            full_refresh=False,
        )
        t_dbt_1 = time.perf_counter_ns()

    if res.returncode != 0 or res.failed_nodes or res.skipped_nodes:
        raise BenchmarkProtocolError(
            "Q2_BUILD_FAILED",
            f"Q2 {arm} dbt build failed (rc={res.returncode}, failed={res.failed_nodes}, skipped={res.skipped_nodes}).",
        )

    # Checkpoint & close final writer inside timer per docs/benchmark.md
    c_chk = duckdb.connect(str(cand_db))
    try:
        c_chk.execute("CHECKPOINT")
    finally:
        c_chk.close()
    t_total_1 = time.perf_counter_ns()

    # Parity digest computed OUTSIDE timer!
    digest_res = compute_business_digest(cand_db, settings)
    total_rows = sum(r.row_count for r in digest_res.relations)
    spill_bytes = _dir_size_bytes(spill_dir)
    return (
        (t_total_1 - t_total_0) / 1_000_000.0,
        (t_dbt_1 - t_dbt_0) / 1_000_000.0,
        total_rows,
        digest_res.business_digest,
        spill_bytes,
    )


def run_benchmark_suite(
    *,
    preset: str,
    seed: int,
    settings: RuntimeSettings,
    repetitions: int = 3,
    pairs: Sequence[str] = ALL_PAIRS,
    mart_strategy: str = "p1_partition_replace",
    booking_target_override: int | None = None,
    customer_pool_override: int | None = None,
    synthetic_legs_override: int | None = None,
    run_id_override: str | None = None,
    keep_workspace: bool = False,
) -> BenchmarkRunResult:
    """Execute controlled Q1/Q2/Q3 benchmark pairs with parity verification, plans, CSV, and summary."""
    import json

    from travel_dwh.ingest.manifest import load_sealed_batch
    from travel_dwh.sources.synthetic import load_staged_delivery_bundle

    selected_pairs = tuple(p.upper() for p in pairs)
    stamp = dt.datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    run_id = run_id_override or f"bench_{preset}_s{seed}_{stamp}_{uuid.uuid4().hex[:6]}"
    bench_root = settings.data_root / "benchmarks"
    output_dir = bench_root / run_id
    latest_dir = bench_root / "latest"
    plans_dir = output_dir / "plans"
    work_dir = output_dir / "_workspace"
    plans_dir.mkdir(parents=True, exist_ok=True)
    work_dir.mkdir(parents=True, exist_ok=True)

    params = resolve_sim_parameters(
        preset=preset,
        seed=seed,
        repo_root=settings.repo_root,
        booking_target=booking_target_override,
        customer_pool=customer_pool_override,
        synthetic_legs=synthetic_legs_override,
    )
    pf = check_scale_preflight(
        preset=preset,
        booking_target=params.booking_target,
        flight_count=params.synthetic_legs,
        target_dir=output_dir,
        settings=settings,
    )
    if not pf.ok:
        return BenchmarkRunResult(
            run_id=run_id,
            ok=False,
            complete=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            preset=preset,
            seed=seed,
            output_dir=output_dir,
            latest_dir=latest_dir,
            pairs={},
            trials=[],
            message=pf.error_message or "Scale preflight blocked benchmark allocation.",
        )

    # 1) Generate & seal immutable synthetic A & B deliveries once (or reuse existing workspace for pair-by-pair runs).
    staged_dir = work_dir / "staged_deliveries"
    ds_dir = work_dir / "dataset"
    if (ds_dir / "raw_batches" / "A" / "batch_manifest.json").is_file() and (
        ds_dir / "raw_batches" / "B" / "batch_manifest.json"
    ).is_file():
        sealed_a = load_sealed_batch(ds_dir, "A", verify=False)
        sealed_b = load_sealed_batch(ds_dir, "B", verify=False)
    else:
        if (staged_dir / "generation_summary.json").is_file():
            bundle = load_staged_delivery_bundle(bundle_dir=staged_dir)
        else:
            bundle = generate_commercial_deliveries(params=params, output_dir=staged_dir, settings=settings)
        identity = build_identity_document(
            dataset_id=f"bench_{preset}",
            mode="synthetic",
            base_digest=compute_synthetic_base_digest(params),
            generator_version=GENERATOR_VERSION,
            seed=seed,
            preset=preset,
            business_parameters=params.business_parameters_dict(),
        )
        sealed_a = seal_batch_delivery(dataset_dir=ds_dir, identity_doc=identity, delivery=bundle.batch_a_delivery, settings=settings)
        sealed_b = seal_batch_delivery(dataset_dir=ds_dir, identity_doc=identity, delivery=bundle.batch_b_delivery, settings=settings)

    adm_a = classify_sealed_batches([sealed_a], settings)
    adm_ab = classify_sealed_batches([sealed_a, sealed_b], settings)
    assert adm_a.ok and adm_ab.ok

    cal_starts = [
        str(fm["period_start"])
        for sb in (sealed_a, sealed_b)
        for fm in sb.feed_manifests.values()
        if fm.get("period_start")
    ]
    cal_ends = [
        str(fm["period_end"])
        for sb in (sealed_a, sealed_b)
        for fm in sb.feed_manifests.values()
        if fm.get("period_end")
    ]
    cal_start = min(cal_starts) if cal_starts else "2025-01-01"
    cal_end = max(cal_ends) if cal_ends else "2025-02-03"
    cutoff_a_iso = str(sealed_a.batch_manifest["cutoff_utc"])
    cutoff_b_iso = str(sealed_b.batch_manifest["cutoff_utc"])

    # 2) Build untouched closed Reference A and Reference B warehouses once outside timers (reusable across pair runs).
    ref_a_dir = work_dir / "ref_A"
    ref_a_db = ref_a_dir / "candidate" / "warehouse.duckdb"
    if not ref_a_db.is_file():
        ref_a_db, _ = prepare_candidate_db(
            run_dir=ref_a_dir, sealed_batches=[sealed_a], dispositions=adm_a.dispositions, settings=settings
        )
        prof_a = generate_run_profile(run_dir=ref_a_dir, candidate_db=ref_a_db, settings=settings)
        res_a = invoke_dbt(
            subcommand=["build"],
            invocation_name="ref_a_build",
            run_dir=ref_a_dir,
            profiles_dir=prof_a.parent,
            settings=settings,
            dbt_vars={
                "cutoff_utc": cutoff_a_iso,
                "dataset_mode": "synthetic",
                "incremental_mode": False,
                "mart_strategy": "p0_full",
                "calendar_start": cal_start,
                "calendar_end": cal_end,
            },
            full_refresh=True,
        )
        assert res_a.returncode == 0, res_a.stdout + res_a.stderr
        c_a = duckdb.connect(str(ref_a_db))
        try:
            c_a.execute("CHECKPOINT")
        finally:
            c_a.close()
    ref_a_digest_file = work_dir / "ref_a_digest.txt"
    if ref_a_digest_file.is_file():
        ref_a_digest = ref_a_digest_file.read_text(encoding="utf-8").strip()
    else:
        ref_a_digest = compute_business_digest(ref_a_db, settings).business_digest
        ref_a_digest_file.write_text(ref_a_digest, encoding="utf-8")

    # Reference B (full build through B) used for Q1 & Q3 queries and Q2 non-noop verification!
    ref_b_dir = work_dir / "ref_B"
    ref_b_db = ref_b_dir / "candidate" / "warehouse.duckdb"
    if not ref_b_db.is_file():
        ref_b_db, _ = prepare_candidate_db(
            run_dir=ref_b_dir, sealed_batches=[sealed_a, sealed_b], dispositions=adm_ab.dispositions, settings=settings
        )
        prof_b = generate_run_profile(run_dir=ref_b_dir, candidate_db=ref_b_db, settings=settings)
        res_b = invoke_dbt(
            subcommand=["build"],
            invocation_name="ref_b_build",
            run_dir=ref_b_dir,
            profiles_dir=prof_b.parent,
            settings=settings,
            dbt_vars={
                "cutoff_utc": cutoff_b_iso,
                "dataset_mode": "synthetic",
                "incremental_mode": False,
                "mart_strategy": "p0_full",
                "calendar_start": cal_start,
                "calendar_end": cal_end,
            },
            full_refresh=True,
        )
        assert res_b.returncode == 0, res_b.stdout + res_b.stderr
        c_b = duckdb.connect(str(ref_b_db))
        try:
            c_b.execute("CHECKPOINT")
        finally:
            c_b.close()

    c_b = duckdb.connect(str(ref_b_db), read_only=True)
    try:
        q1_min_day, q1_max_day = c_b.execute(
            "SELECT CAST(MIN(booking_date_utc) AS VARCHAR), CAST(MAX(booking_date_utc) AS VARCHAR) "
            "FROM marts.mart_booking_cohort_daily"
        ).fetchone()
        b_cnt = int(c_b.execute("SELECT COUNT(*) FROM facts.fact_bookings").fetchone()[0])
        p_cnt = int(c_b.execute("SELECT COUNT(*) FROM facts.fact_payments").fetchone()[0])
        r_cnt = int(c_b.execute("SELECT COUNT(*) FROM facts.fact_refunds").fetchone()[0])
        f_cnt = int(c_b.execute("SELECT COUNT(*) FROM facts.fact_flight_operations").fetchone()[0])
    finally:
        c_b.close()

    ref_b_digest_file = work_dir / "ref_b_digest.txt"
    if ref_b_digest_file.is_file():
        ref_b_digest = ref_b_digest_file.read_text(encoding="utf-8").strip()
    else:
        ref_b_digest = compute_business_digest(ref_b_db, settings).business_digest
        ref_b_digest_file.write_text(ref_b_digest, encoding="utf-8")

    plan_b_check = compute_delta_impact_plan(
        run_id="q2_precheck", parent_db=ref_a_db, admission=adm_ab, delta_batch_ids=[sealed_b.batch_id]
    )

    # Load any prior trials & pair summaries when extending an existing run_id pair-by-pair (or rep-by-rep for Q2)!
    trials: list[TrialRecord] = []
    pair_summaries: dict[str, PairSummary] = {}
    existing_q2_keys: set[tuple[str, int]] = set()
    existing_trials_csv = output_dir / "trials.csv"
    if run_id_override and existing_trials_csv.is_file():
        with existing_trials_csv.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                tr = TrialRecord(
                    pair=row["pair"],
                    variant=row["variant"],
                    repetition=int(row["repetition"]),
                    order=row["order"],
                    duration_ms=float(row["duration_ms"]),
                    dbt_duration_ms=float(row["dbt_duration_ms"]) if row["dbt_duration_ms"] else None,
                    rows=int(row["rows"]),
                    digest=row["digest"],
                    peak_bytes=int(row["peak_bytes"]) if row["peak_bytes"] else None,
                    spill_bytes=int(row["spill_bytes"]),
                    status=row["status"],
                )
                if row["pair"] not in selected_pairs:
                    trials.append(tr)
                elif row["pair"] == "Q2":
                    trials.append(tr)
                    existing_q2_keys.add((tr.variant, tr.repetition))
    existing_parity_json = output_dir / "parity.json"
    if run_id_override and existing_parity_json.is_file():
        prev_par = json.loads(existing_parity_json.read_text(encoding="utf-8"))
        for pk, pv in prev_par.get("pairs", {}).items():
            if pk not in selected_pairs:
                pair_summaries[pk] = PairSummary(**pv)

    # 3) PAIR Q1 · Serving (atomic facts pre-agg join vs mart_booking_cohort_daily)
    if "Q1" in selected_pairs:
        q1_win = (str(q1_min_day), str(q1_max_day))
        verify_predicate_equivalence(pair="Q1", baseline_window=q1_win, candidate_window=q1_win)
        q1_base_sql = _load_benchmark_sql(settings.repo_root, "q1_baseline.sql").format(
            start_date=q1_win[0], end_date=q1_win[1]
        )
        q1_mart_sql = _load_benchmark_sql(settings.repo_root, "q1_mart.sql").format(
            start_date=q1_win[0], end_date=q1_win[1]
        )
        # Warm-up (discarded)
        for variant, sql in (("baseline", q1_base_sql), ("candidate", q1_mart_sql)):
            dur, rcnt, dig, sp = _timed_duckdb_query(
                db_path=ref_b_db, sql=sql, settings=settings, spill_dir=work_dir / "spill_q1"
            )
            trials.append(TrialRecord("Q1", variant, 0, "WARMUP", round(dur, 3), None, rcnt, dig, None, sp, "WARMUP_DISCARDED"))
        # Alternating AB, BA, AB...
        for rep in range(1, repetitions + 1):
            order_label = "AB" if rep % 2 == 1 else "BA"
            seq = (
                [("baseline", q1_base_sql), ("candidate", q1_mart_sql)]
                if order_label == "AB"
                else [("candidate", q1_mart_sql), ("baseline", q1_base_sql)]
            )
            arm_out: dict[str, tuple[int, str]] = {}
            for variant, sql in seq:
                dur, rcnt, dig, sp = _timed_duckdb_query(
                    db_path=ref_b_db, sql=sql, settings=settings, spill_dir=work_dir / "spill_q1"
                )
                arm_out[variant] = (rcnt, dig)
                trials.append(TrialRecord("Q1", variant, rep, order_label, round(dur, 3), None, rcnt, dig, None, sp, "PASS"))
            verify_arm_parity(
                pair="Q1",
                baseline_rows=arm_out["baseline"][0],
                baseline_digest=arm_out["baseline"][1],
                candidate_rows=arm_out["candidate"][0],
                candidate_digest=arm_out["candidate"][1],
            )
        # EXPLAIN ANALYZE outside timers
        (plans_dir / "q1_baseline.txt").write_text(
            _capture_explain_analyze(db_path=ref_b_db, sql=q1_base_sql, settings=settings), encoding="utf-8"
        )
        (plans_dir / "q1_mart.txt").write_text(
            _capture_explain_analyze(db_path=ref_b_db, sql=q1_mart_sql, settings=settings), encoding="utf-8"
        )
        pair_summaries["Q1"] = _summarize_pair(
            pair="Q1",
            window_start=q1_win[0],
            window_end=q1_win[1],
            trials=trials,
            min_measured=3,
            extra={"warehouse_db_bytes": ref_b_db.stat().st_size},
        )

    # 4) PAIR Q3 · Files (unpartitioned Parquet vs Hive day-partitioned Parquet, same 7-day range)
    if "Q3" in selected_pairs:
        q3_meta = _build_q3_parquet_layouts(
            warehouse_b_db=ref_b_db, layout_root=work_dir / "q3_parquet", settings=settings
        )
        q3_win = (str(q3_meta["window_start"]), str(q3_meta["window_end"]))
        verify_predicate_equivalence(pair="Q3", baseline_window=q3_win, candidate_window=q3_win)
        q3_base_sql = _load_benchmark_sql(settings.repo_root, "q3_unpartitioned.sql").format(
            unpartitioned_glob=q3_meta["unpartitioned_glob"], start_date=q3_win[0], end_date=q3_win[1]
        )
        q3_part_sql = _load_benchmark_sql(settings.repo_root, "q3_partitioned.sql").format(
            partitioned_glob=q3_meta["partitioned_glob"], start_date=q3_win[0], end_date=q3_win[1]
        )
        for variant, sql in (("baseline", q3_base_sql), ("candidate", q3_part_sql)):
            dur, rcnt, dig, sp = _timed_duckdb_query(
                db_path=None, sql=sql, settings=settings, spill_dir=work_dir / "spill_q3"
            )
            trials.append(TrialRecord("Q3", variant, 0, "WARMUP", round(dur, 3), None, rcnt, dig, None, sp, "WARMUP_DISCARDED"))
        for rep in range(1, repetitions + 1):
            order_label = "AB" if rep % 2 == 1 else "BA"
            seq = (
                [("baseline", q3_base_sql), ("candidate", q3_part_sql)]
                if order_label == "AB"
                else [("candidate", q3_part_sql), ("baseline", q3_base_sql)]
            )
            arm_out = {}
            for variant, sql in seq:
                dur, rcnt, dig, sp = _timed_duckdb_query(
                    db_path=None, sql=sql, settings=settings, spill_dir=work_dir / "spill_q3"
                )
                arm_out[variant] = (rcnt, dig)
                trials.append(TrialRecord("Q3", variant, rep, order_label, round(dur, 3), None, rcnt, dig, None, sp, "PASS"))
            verify_arm_parity(
                pair="Q3",
                baseline_rows=arm_out["baseline"][0],
                baseline_digest=arm_out["baseline"][1],
                candidate_rows=arm_out["candidate"][0],
                candidate_digest=arm_out["candidate"][1],
            )
        (plans_dir / "q3_unpartitioned.txt").write_text(
            _capture_explain_analyze(db_path=None, sql=q3_base_sql, settings=settings), encoding="utf-8"
        )
        (plans_dir / "q3_partitioned.txt").write_text(
            _capture_explain_analyze(db_path=None, sql=q3_part_sql, settings=settings), encoding="utf-8"
        )
        pair_summaries["Q3"] = _summarize_pair(
            pair="Q3",
            window_start=q3_win[0],
            window_end=q3_win[1],
            trials=trials,
            min_measured=3,
            extra={
                "unpartitioned_file_count": q3_meta["unpartitioned_file_count"],
                "unpartitioned_bytes": q3_meta["unpartitioned_bytes"],
                "partitioned_total_file_count": q3_meta["partitioned_total_file_count"],
                "partitioned_selected_file_count": q3_meta["partitioned_selected_file_count"],
                "partitioned_selected_bytes": q3_meta["partitioned_selected_bytes"],
                "total_movement_rows": q3_meta["total_movement_rows"],
            },
        )

    # 5) PAIR Q2 · Refresh (fresh full build through B vs closed copy of A + impacted B under p1_partition_replace)
    if "Q2" in selected_pairs:
        verify_q2_state_not_noop(
            active_a_digest=ref_a_digest,
            full_b_digest=ref_b_digest,
            changed_keys=plan_b_check.total_changed_keys,
        )
        # Warm-up (1 per variant, reset before each!)
        for variant in ("baseline", "candidate"):
            if (variant, 0) in existing_q2_keys:
                continue
            t_tot, t_dbt, rcnt, dig, sp = _run_q2_arm(
                arm=variant,
                trial_dir=work_dir / f"q2_warmup_{variant}",
                ref_a_db=ref_a_db,
                sealed_a=sealed_a,
                sealed_b=sealed_b,
                dispositions_ab=adm_ab.dispositions,
                settings=settings,
                mart_strategy=mart_strategy,
                cutoff_b_iso=cutoff_b_iso,
                cal_start=cal_start,
                cal_end=cal_end,
                admission_ab=adm_ab,
            )
            trials.append(TrialRecord("Q2", variant, 0, "WARMUP", round(t_tot, 3), round(t_dbt, 3), rcnt, dig, None, sp, "WARMUP_DISCARDED"))
            shutil.rmtree(work_dir / f"q2_warmup_{variant}", ignore_errors=True)

        for rep in range(1, repetitions + 1):
            if ("baseline", rep) in existing_q2_keys and ("candidate", rep) in existing_q2_keys:
                continue
            order_label = "AB" if rep % 2 == 1 else "BA"
            seq_arms = ("baseline", "candidate") if order_label == "AB" else ("candidate", "baseline")
            arm_out = {}
            for variant in seq_arms:
                tdir = work_dir / f"q2_rep{rep}_{variant}"
                t_tot, t_dbt, rcnt, dig, sp = _run_q2_arm(
                    arm=variant,
                    trial_dir=tdir,
                    ref_a_db=ref_a_db,
                    sealed_a=sealed_a,
                    sealed_b=sealed_b,
                    dispositions_ab=adm_ab.dispositions,
                    settings=settings,
                    mart_strategy=mart_strategy,
                    cutoff_b_iso=cutoff_b_iso,
                    cal_start=cal_start,
                    cal_end=cal_end,
                    admission_ab=adm_ab,
                )
                arm_out[variant] = (rcnt, dig)
                trials.append(TrialRecord("Q2", variant, rep, order_label, round(t_tot, 3), round(t_dbt, 3), rcnt, dig, None, sp, "PASS"))
                shutil.rmtree(tdir, ignore_errors=True)
            verify_arm_parity(
                pair="Q2",
                baseline_rows=arm_out["baseline"][0],
                baseline_digest=arm_out["baseline"][1],
                candidate_rows=arm_out["candidate"][0],
                candidate_digest=arm_out["candidate"][1],
            )
        pair_summaries["Q2"] = _summarize_pair(
            pair="Q2",
            window_start=cal_start,
            window_end=cal_end,
            trials=trials,
            min_measured=3,
            extra={
                "mart_strategy": mart_strategy,
                "changed_keys": plan_b_check.total_changed_keys,
                "impacted_cohort_days": len(plan_b_check.impacted_cohort_days),
                "impacted_cashflow_days": len(plan_b_check.impacted_cashflow_days),
                "ref_a_db_bytes": ref_a_db.stat().st_size,
            },
        )

    # Clean up bulky disposable _workspace unless caller explicitly requested --keep-workspace for a follow-up pair!
    if not keep_workspace:
        shutil.rmtree(work_dir, ignore_errors=True)

    # 6) Persist environment.json, trials.csv, parity.json, summary.md
    rss_mib = probe_peak_rss_mib()
    env_doc = {
        "run_id": run_id,
        "recorded_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "python_version": sys.version.split()[0],
        "duckdb_version": duckdb.__version__,
        "available_ram_mib": probe_available_ram_mib(),
        "peak_rss_mib": rss_mib,
        "free_disk_gib": round(shutil.disk_usage(output_dir).free / (1024**3), 2),
        "git_revision": detect_git_revision(settings.repo_root),
        "transform_hash": compute_transform_hash(settings.repo_root),
        "preset": preset,
        "seed": seed,
        "mart_strategy": mart_strategy,
        "settings": settings.to_sanitized_dict(),
        "entity_counts": {
            "flights": f_cnt,
            "bookings": b_cnt,
            "payments": p_cnt,
            "refunds": r_cnt,
            "changed_keys_b": plan_b_check.total_changed_keys,
        },
        "cache_caveat": "OS page cache treated as uncontrolled warm across alternating AB/BA/AB trials; system caches are never flushed.",
    }
    atomic_write_json(output_dir / "environment.json", env_doc)

    with (output_dir / "trials.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "pair",
                "variant",
                "repetition",
                "order",
                "duration_ms",
                "dbt_duration_ms",
                "rows",
                "digest",
                "peak_bytes",
                "spill_bytes",
                "status",
            ]
        )
        for tr in trials:
            writer.writerow(
                [
                    tr.pair,
                    tr.variant,
                    tr.repetition,
                    tr.order,
                    tr.duration_ms,
                    "" if tr.dbt_duration_ms is None else tr.dbt_duration_ms,
                    tr.rows,
                    tr.digest,
                    "" if tr.peak_bytes is None else tr.peak_bytes,
                    tr.spill_bytes,
                    tr.status,
                ]
            )

    all_complete = all(p in pair_summaries and pair_summaries[p].complete for p in ALL_PAIRS)
    all_valid = all(pair_summaries[p].valid for p in pair_summaries)

    parity_doc = {
        "run_id": run_id,
        "preset": preset,
        "seed": seed,
        "repetitions": repetitions,
        "complete": all_complete,
        "all_valid": all_valid,
        "cache_caveat": env_doc["cache_caveat"],
        "pairs": {k: pair_summaries[k].to_dict() for k in ALL_PAIRS if k in pair_summaries},
    }
    atomic_write_json(output_dir / "parity.json", parity_doc)

    lines = [
        f"# Benchmark Summary · `{run_id}`",
        "",
        f"- **Preset:** `{preset}` (seed `{seed}`, bookings=`{b_cnt}`, payments=`{p_cnt}`, refunds=`{r_cnt}`, flights=`{f_cnt}`)",
        f"- **Repetitions:** 1 discarded warm-up + `{repetitions}` alternating AB/BA/AB measured trials per arm",
        f"- **Complete (Q1+Q2+Q3, >=3 valid trials/arm):** `{all_complete}`",
        f"- **Cache caveat:** {env_doc['cache_caveat']}",
        "",
        "| Pair | Window | Baseline median (ms) | Candidate median (ms) | Ratio (base/cand) | Parity | Rows |",
        "|---|---|---:|---:|---:|---|---:|",
    ]
    for p in ALL_PAIRS:
        if p not in pair_summaries:
            continue
        ps = pair_summaries[p]
        win_txt = f"`{ps.window_start}`..`{ps.window_end}`" if ps.window_start else "—"
        ratio_txt = f"{ps.speedup_ratio:.2f}x" if ps.speedup_ratio is not None else "—"
        lines.append(
            f"| {ps.pair} | {win_txt} | {ps.baseline_median_ms} | {ps.candidate_median_ms} | {ratio_txt} | {'PASS' if ps.parity_ok else 'FAIL'} | {ps.rows} |"
        )
    (output_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Sync latest/ cleanly (excluding bulky _workspace)
    if latest_dir.exists():
        shutil.rmtree(latest_dir)
    shutil.copytree(output_dir, latest_dir, ignore=shutil.ignore_patterns("_workspace"))

    return BenchmarkRunResult(
        run_id=run_id,
        ok=all_valid,
        complete=all_complete,
        exit_code=EXIT_OK if all_valid else EXIT_EXECUTION_OR_INTEGRITY,
        preset=preset,
        seed=seed,
        output_dir=output_dir,
        latest_dir=latest_dir,
        pairs=pair_summaries,
        trials=trials,
        message=(
            f"Completed benchmark '{run_id}' (preset={preset}, seed={seed}, complete={all_complete})."
            if all_valid
            else f"Benchmark '{run_id}' failed parity or completeness controls."
        ),
    )
