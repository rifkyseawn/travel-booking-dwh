"""Command-line entry point for the Travel Booking & Flight Operations DWH."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from travel_dwh import __version__
from travel_dwh.batch.backfill import run_backfill, verify_active_release
from travel_dwh.batch.context import StaleGenerationError
from travel_dwh.batch.lock import WriterLockError
from travel_dwh.batch.retry import retry_sealed_batch
from travel_dwh.batch.runner import run_golden_batch, run_golden_demo, run_synthetic_sequence
from travel_dwh.config import (
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    ConfigError,
    resolve_settings,
)
from travel_dwh.doctor import format_doctor_json, run_doctor
from travel_dwh.ingest.manifest import ManifestError
from travel_dwh.publish.freeze import ReleaseIntegrityError
from travel_dwh.publish.gate import RendererCallable
from travel_dwh.publish.pointer import PointerCommitError
from travel_dwh.publish.recovery import rollback_to_release
from travel_dwh.report.export import rebuild_dataset_report

PLANNED_COMMANDS: dict[str, str] = {
    "doctor": "Check runtime, installed packages, disk headroom, paths, and writer locks",
    "demo": "Run the reproducible golden A -> B -> replay B -> rejected C demonstration",
    "run": "Ingest, transform, reconcile, and publish a dataset batch or delivery sequence",
    "acquire-bts": "Explicitly download or inspect the January 2025 BTS Reporting Carrier snapshot",
    "verify": "Validate active release integrity, independent raw controls, and optional full rebuild parity",
    "backfill": "Recompute affected history for an inclusive UTC date range against the active cutoff",
    "retry": "Retry a failed batch using its immutable stored raw inputs and receipt plan",
    "rollback": "Repoint a dataset under lock to an intact ancestor release with an audit reason",
    "report": "Rebuild derived HTML, run health, and automated 17-item review from pinned evidence",
    "benchmark": "Run controlled equivalent workload benchmark pairs with parity checks",
    "export": "Export approved marts to an isolated local target package (e.g., BigQuery)",
    "stage": "Execute a single scheduled pipeline stage with sealed stage receipts",
}


def get_default_renderer() -> RendererCallable | None:
    """Return the production offline HTML renderer bound into the publication boundary."""
    try:
        from travel_dwh.report.render import render_candidate_dashboard
    except ImportError:
        return None
    return render_candidate_dashboard


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level CLI parser listing all documented subcommands."""
    parser = argparse.ArgumentParser(
        prog="travel-dwh",
        description=(
            "Travel Booking & Flight Operations Data Warehouse CLI. "
            "All transactions are synthetic; offline local execution is the default."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "--data-root",
        default=None,
        help="Override runtime data root directory (default: var under repository root)",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Override derived HTML report output path",
    )
    parser.add_argument(
        "--memory-limit",
        default=None,
        help="Override DuckDB memory limit (e.g., 2GB, 1GB)",
    )
    parser.add_argument(
        "--duckdb-threads",
        default=None,
        help="Override DuckDB worker thread count",
    )
    parser.add_argument(
        "--dbt-threads",
        default=None,
        help="Override dbt worker thread count",
    )
    parser.add_argument(
        "--spill-dir",
        default=None,
        help="Override DuckDB spill directory",
    )
    parser.add_argument(
        "--disk-floor-gib",
        default=None,
        help="Override free disk space floor in GiB",
    )
    parser.add_argument(
        "--chunk-size",
        default=None,
        help="Override synthetic generator chunk size (1..50000)",
    )

    subparsers = parser.add_subparsers(
        dest="command",
        title="commands",
        metavar="<command>",
    )

    doctor_parser = subparsers.add_parser(
        "doctor",
        help=PLANNED_COMMANDS["doctor"],
        description=PLANNED_COMMANDS["doctor"],
    )
    doctor_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON diagnostics",
    )

    demo_parser = subparsers.add_parser(
        "demo",
        help=PLANNED_COMMANDS["demo"],
        description=PLANNED_COMMANDS["demo"],
    )
    demo_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON demo summary",
    )

    run_parser = subparsers.add_parser(
        "run",
        help=PLANNED_COMMANDS["run"],
        description=PLANNED_COMMANDS["run"],
    )
    run_parser.add_argument(
        "--mode",
        required=True,
        choices=("golden", "synthetic", "bts"),
        help="Execution source mode",
    )
    run_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    run_parser.add_argument(
        "--batch",
        default=None,
        help="Explicit golden batch ID (A, B, C, or C2) for --mode golden",
    )
    run_parser.add_argument(
        "--fixture-root",
        default=None,
        help="Isolated modified golden fixture copy directory for practice exercises (forbids dataset 'golden')",
    )
    run_parser.add_argument(
        "--preset",
        default="small",
        choices=("small", "medium", "scale"),
        help="sim-v2 preset size for synthetic or bts mode (default: small)",
    )
    run_parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic unsigned 64-bit simulator seed (default: 42)",
    )
    run_parser.add_argument(
        "--as-of",
        default=None,
        help="Optional declared UTC cutoff date (YYYY-MM-DD, e.g. 2025-02-02 or 2025-02-03)",
    )
    run_parser.add_argument(
        "--input",
        dest="input_path",
        default=None,
        help="Pre-acquired verified BTS snapshot archive path for --mode bts",
    )
    run_parser.add_argument(
        "--mart-strategy",
        choices=("p0_full", "p1_partition_replace"),
        default="p0_full",
        help="Mart refresh strategy (default: p0_full)",
    )
    run_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON execution summary",
    )

    report_parser = subparsers.add_parser(
        "report",
        help=PLANNED_COMMANDS["report"],
        description=PLANNED_COMMANDS["report"],
    )
    report_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    report_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON report summary",
    )

    verify_parser = subparsers.add_parser(
        "verify",
        help=PLANNED_COMMANDS["verify"],
        description=PLANNED_COMMANDS["verify"],
    )
    verify_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    verify_parser.add_argument(
        "--compare-full",
        action="store_true",
        help="Rebuild an isolated full warehouse from accepted manifests and prove T22 parity",
    )
    verify_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON verification summary",
    )

    backfill_parser = subparsers.add_parser(
        "backfill",
        help=PLANNED_COMMANDS["backfill"],
        description=PLANNED_COMMANDS["backfill"],
    )
    backfill_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    backfill_parser.add_argument(
        "--from",
        dest="from_date",
        required=True,
        help="Inclusive UTC/local start date (YYYY-MM-DD)",
    )
    backfill_parser.add_argument(
        "--to",
        dest="to_date",
        required=True,
        help="Inclusive UTC/local end date (YYYY-MM-DD)",
    )
    backfill_parser.add_argument(
        "--mart-strategy",
        choices=("p0_full", "p1_partition_replace"),
        default="p0_full",
        help="Mart refresh strategy (default: p0_full)",
    )
    backfill_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON backfill summary",
    )

    retry_parser = subparsers.add_parser(
        "retry",
        help=PLANNED_COMMANDS["retry"],
        description=PLANNED_COMMANDS["retry"],
    )
    retry_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    retry_parser.add_argument("--batch", required=True, help="Sealed batch ID to retry")
    retry_parser.add_argument(
        "--max-attempts",
        type=int,
        default=3,
        help="Maximum attempts for transient exit code 4 failures (default: 3)",
    )
    retry_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON retry summary",
    )

    rollback_parser = subparsers.add_parser(
        "rollback",
        help=PLANNED_COMMANDS["rollback"],
        description=PLANNED_COMMANDS["rollback"],
    )
    rollback_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    rollback_parser.add_argument("--release", required=True, help="Intact ancestor release ID")
    rollback_parser.add_argument("--reason", required=True, help="Audit reason for rollback")
    rollback_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON rollback summary",
    )

    acquire_bts_parser = subparsers.add_parser(
        "acquire-bts",
        help=PLANNED_COMMANDS["acquire-bts"],
        description=PLANNED_COMMANDS["acquire-bts"],
    )
    acquire_bts_parser.add_argument(
        "--period",
        required=True,
        help="BTS reporting period (YYYY-MM, currently 2025-01)",
    )
    acquire_bts_parser.add_argument(
        "--output",
        dest="output_file",
        default=None,
        help="Target path for online HTTPS acquisition (e.g. data/inbox/bts-2025-01.zip)",
    )
    acquire_bts_parser.add_argument(
        "--input",
        dest="input_file",
        default=None,
        help="Pre-downloaded local BTS ZIP/CSV path for offline inspection and companion sealing",
    )
    acquire_bts_parser.add_argument(
        "--variant",
        choices=("PREZIP", "SELECTOR"),
        default="PREZIP",
        help="BTS artifact variant for --input local inspection (PREZIP or SELECTOR)",
    )
    acquire_bts_parser.add_argument(
        "--source-url",
        default=None,
        help="Declared official source URL for --input local inspection",
    )
    acquire_bts_parser.add_argument(
        "--original-acquisition-date",
        default=None,
        help="Optional user-declared original acquisition date (YYYY-MM-DD) for --input local inspection",
    )
    acquire_bts_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON acquisition summary",
    )

    stage_parser = subparsers.add_parser(
        "stage",
        help=PLANNED_COMMANDS["stage"],
        description=PLANNED_COMMANDS["stage"],
    )
    stage_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    stage_parser.add_argument("--run-id", required=True, help="Unique scheduled run identifier")
    stage_parser.add_argument(
        "--step",
        required=True,
        choices=("ingest", "validate", "build", "reconcile", "publish", "report"),
        help="Pipeline stage to execute",
    )
    stage_parser.add_argument(
        "--cutoff",
        required=True,
        help="Explicit UTC midnight cutoff (YYYY-MM-DD or YYYY-MM-DDT00:00:00Z)",
    )
    stage_parser.add_argument(
        "--batch",
        default=None,
        help="Optional explicit batch ID when not using --manifest-map",
    )
    stage_parser.add_argument(
        "--fixture-root",
        default=None,
        help="Optional delivery fixture root directory",
    )
    stage_parser.add_argument(
        "--manifest-map",
        default=None,
        help="Explicit JSON file mapping UTC cutoff dates/timestamps to batch deliveries",
    )
    stage_parser.add_argument(
        "--mart-strategy",
        choices=("p0_full", "p1_partition_replace"),
        default="p0_full",
        help="Mart refresh strategy (default: p0_full)",
    )
    stage_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit tiny XCom-safe JSON stage receipt summary",
    )

    bench_parser = subparsers.add_parser(
        "benchmark",
        help=PLANNED_COMMANDS["benchmark"],
        description=PLANNED_COMMANDS["benchmark"],
    )
    bench_parser.add_argument(
        "--preset",
        choices=("small", "medium", "scale"),
        default="medium",
        help="Workload preset (small for CI smoke, medium for P1 measurement, scale manual)",
    )
    bench_parser.add_argument("--seed", type=int, default=42, help="Deterministic simulator seed (default: 42)")
    bench_parser.add_argument(
        "--repetitions",
        type=int,
        default=3,
        help="Measured alternating pairs per workload after 1 discarded warm-up (default: 3)",
    )
    bench_parser.add_argument(
        "--mart-strategy",
        choices=("p0_full", "p1_partition_replace"),
        default="p1_partition_replace",
        help="Q2 candidate mart strategy (default: p1_partition_replace)",
    )
    bench_parser.add_argument(
        "--pairs",
        default="Q1,Q2,Q3",
        help="Comma-separated workload pairs to run (default: Q1,Q2,Q3)",
    )
    bench_parser.add_argument(
        "--run-id",
        default=None,
        help="Optional explicit benchmark run ID to create or extend across pair-by-pair runs",
    )
    bench_parser.add_argument(
        "--keep-workspace",
        action="store_true",
        help="Retain _workspace reference DBs after finishing so another --pairs step can reuse them",
    )
    bench_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON benchmark summary",
    )

    export_parser = subparsers.add_parser(
        "export",
        help=PLANNED_COMMANDS["export"],
        description=PLANNED_COMMANDS["export"],
    )
    export_parser.add_argument("--dataset", required=True, help="Target dataset ID")
    export_parser.add_argument(
        "--target",
        required=True,
        choices=("bigquery",),
        help="Offline serving export target (bigquery)",
    )
    export_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON export summary",
    )

    implemented = {
        "doctor",
        "demo",
        "run",
        "report",
        "verify",
        "backfill",
        "retry",
        "rollback",
        "acquire-bts",
        "stage",
        "benchmark",
        "export",
    }
    for cmd_name, cmd_help in PLANNED_COMMANDS.items():
        if cmd_name in implemented:
            continue
        sub = subparsers.add_parser(cmd_name, help=cmd_help, description=cmd_help)
        sub.set_defaults(_cmd_name=cmd_name)

    return parser


def _collect_cli_overrides(args: argparse.Namespace) -> dict[str, Any]:
    overrides: dict[str, Any] = {}
    for attr in (
        "data_root",
        "memory_limit",
        "duckdb_threads",
        "dbt_threads",
        "spill_dir",
        "disk_floor_gib",
        "chunk_size",
    ):
        val = getattr(args, attr, None)
        if val is not None:
            overrides[attr] = val
    return overrides


def main(argv: Sequence[str] | None = None, *, repo_root: Path | None = None) -> int:
    """Parse CLI arguments and dispatch to the selected subcommand."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if not args.command:
        parser.print_help()
        return EXIT_USAGE_OR_CONFIG

    try:
        settings = resolve_settings(
            repo_root=repo_root,
            cli_overrides=_collect_cli_overrides(args),
        )
    except ConfigError as exc:
        print(f"travel-dwh configuration error: {exc}", file=sys.stderr)
        return EXIT_USAGE_OR_CONFIG

    out_path = Path(args.output) if args.output is not None else None

    if args.command == "doctor":
        report = run_doctor(settings)
        if args.as_json:
            print(format_doctor_json(report))
        else:
            print(report.format_text())
        return report.exit_code

    if args.command == "demo":
        res = run_golden_demo(settings=settings, output_path=out_path)
        if args.as_json:
            print(json.dumps(res.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res.ok else sys.stderr
            print(f"[{'PASS' if res.ok else 'FAIL'}] demo: {res.message}", file=stream)
            if res.report and res.report.public_export_path:
                print(f"  dashboard={res.report.public_export_path}", file=stream)
            if res.report and res.report.review_path:
                print(f"  review={res.report.review_path}", file=stream)
        return res.exit_code

    if args.command == "run":
        try:
            if args.mode == "golden":
                if not args.batch:
                    print("travel-dwh run error: --mode golden requires --batch (A, B, C, or C2).", file=sys.stderr)
                    return EXIT_USAGE_OR_CONFIG
                if args.input_path is not None or args.as_of is not None:
                    print("travel-dwh run error: --input and --as-of are not valid with --mode golden.", file=sys.stderr)
                    return EXIT_USAGE_OR_CONFIG
                fx_root = Path(args.fixture_root) if args.fixture_root is not None else None
                res = run_golden_batch(
                    dataset_id=args.dataset,
                    batch_id=args.batch,
                    settings=settings,
                    fixture_root=fx_root,
                    output_path=out_path,
                    mart_strategy=args.mart_strategy,
                )
            elif args.mode == "synthetic":
                if args.batch is not None or args.fixture_root is not None or args.input_path is not None:
                    print(
                        "travel-dwh run error: --batch, --fixture-root, and --input are not valid with --mode synthetic.",
                        file=sys.stderr,
                    )
                    return EXIT_USAGE_OR_CONFIG
                res = run_synthetic_sequence(
                    dataset_id=args.dataset,
                    preset=args.preset,
                    seed=args.seed,
                    settings=settings,
                    as_of=args.as_of,
                    output_path=out_path,
                    mart_strategy=args.mart_strategy,
                )
            else:
                try:
                    from travel_dwh.sources.bts import run_bts_sequence
                except ImportError:
                    print("travel-dwh run error: --mode bts is unavailable in this installation.", file=sys.stderr)
                    return EXIT_USAGE_OR_CONFIG
                if not args.input_path:
                    print("travel-dwh run error: --mode bts requires --input <verified-bts-archive>.", file=sys.stderr)
                    return EXIT_USAGE_OR_CONFIG
                res = run_bts_sequence(
                    dataset_id=args.dataset,
                    input_path=Path(args.input_path),
                    preset=args.preset,
                    seed=args.seed,
                    settings=settings,
                    as_of=args.as_of,
                    output_path=out_path,
                    mart_strategy=args.mart_strategy,
                )
        except ConfigError as exc:
            print(f"travel-dwh run error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG

        if args.as_json:
            print(json.dumps(res.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res.ok else sys.stderr
            print(f"[{'PASS' if res.ok else 'FAIL'}] run dataset={res.dataset_id}: {res.message}", file=stream)
            if res.active_release_id:
                print(f"  active_release={res.active_release_id} digest={res.business_digest}", file=stream)
        return res.exit_code

    if args.command == "report":
        try:
            rep = rebuild_dataset_report(
                dataset_id=args.dataset,
                settings=settings,
                output_path=out_path,
            )
        except ConfigError as exc:
            print(f"travel-dwh report error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        if args.as_json:
            print(json.dumps(rep.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if rep.ok else sys.stderr
            print(f"[{'PASS' if rep.ok else 'FAIL'}] report dataset={rep.dataset_id}: {rep.message}", file=stream)
            if rep.public_export_path:
                print(f"  public_export={rep.public_export_path}", file=stream)
            if rep.dataset_export_path:
                print(f"  dataset_export={rep.dataset_export_path}", file=stream)
            if rep.review_path:
                print(f"  review={rep.review_path}", file=stream)
        return rep.exit_code

    if args.command == "verify":
        try:
            res = verify_active_release(
                dataset_id=args.dataset,
                settings=settings,
                compare_full=bool(args.compare_full),
            )
        except ConfigError as exc:
            print(f"travel-dwh verify error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        if args.as_json:
            print(json.dumps(res.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res.ok else sys.stderr
            print(f"[{'PASS' if res.ok else 'FAIL'}] verify dataset={res.dataset_id}: {res.message}", file=stream)
            if res.release_id:
                print(f"  release={res.release_id} cutoff={res.cutoff_utc} digest={res.business_digest}", file=stream)
            if res.evidence_rel_path:
                print(f"  evidence={res.evidence_rel_path}", file=stream)
        return res.exit_code

    if args.command == "backfill":
        try:
            res = run_backfill(
                dataset_id=args.dataset,
                from_date_str=args.from_date,
                to_date_str=args.to_date,
                settings=settings,
                mart_strategy=args.mart_strategy,
            )
        except ConfigError as exc:
            print(f"travel-dwh backfill error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        if args.as_json:
            print(json.dumps(res.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res.exit_code == 0 else sys.stderr
            print(f"[{res.status}] backfill dataset={res.dataset_id} run={res.run_id}: {res.message}", file=stream)
            if res.evidence_rel_path:
                print(f"  evidence={res.evidence_rel_path}", file=stream)
        return res.exit_code

    if args.command == "retry":
        if args.max_attempts < 1 or args.max_attempts > 10:
            print("travel-dwh retry error: --max-attempts must be between 1 and 10.", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        try:
            res, attempts = retry_sealed_batch(
                dataset_id=args.dataset,
                batch_id=args.batch,
                settings=settings,
                renderer=get_default_renderer(),
                max_attempts=args.max_attempts,
            )
        except (ConfigError, ManifestError) as exc:
            print(f"travel-dwh retry error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        except (WriterLockError, PointerCommitError, StaleGenerationError) as exc:
            print(f"travel-dwh retry transient failure: {exc}", file=sys.stderr)
            return EXIT_TRANSIENT_OR_LOCK
        payload = {
            "run_id": res.run_id,
            "dataset_id": res.dataset_id,
            "batch_id": res.batch_id,
            "status": res.status,
            "exit_code": res.exit_code,
            "attempts": attempts,
            "release_id": res.release_id,
            "reason_code": res.reason_code,
            "check_id": res.check_id,
            "message": res.message,
        }
        if args.as_json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res.exit_code == 0 else sys.stderr
            print(f"[{res.status}] retry dataset={res.dataset_id} batch={res.batch_id} attempts={attempts}: {res.message}", file=stream)
        return res.exit_code

    if args.command == "rollback":
        try:
            rb = rollback_to_release(
                dataset_id=args.dataset,
                target_release_id=args.release,
                reason=args.reason,
                settings=settings,
            )
        except (ConfigError, ValueError) as exc:
            print(f"travel-dwh rollback usage error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        except (WriterLockError, PointerCommitError, StaleGenerationError) as exc:
            print(f"travel-dwh rollback contention error: {exc}", file=sys.stderr)
            return EXIT_TRANSIENT_OR_LOCK
        except ReleaseIntegrityError as exc:
            print(f"travel-dwh rollback integrity error: {exc}", file=sys.stderr)
            return EXIT_EXECUTION_OR_INTEGRITY

        # Refresh derived report after successful rollback!
        rebuild_dataset_report(
            dataset_id=args.dataset,
            settings=settings,
            output_path=out_path,
            allow_public_golden_export=(args.dataset == "golden"),
        )
        payload = {
            "run_id": rb.run_id,
            "dataset_id": args.dataset,
            "previous_release": rb.previous_pointer.release_id,
            "previous_generation": rb.previous_pointer.generation,
            "restored_release": rb.new_pointer.release_id,
            "new_generation": rb.new_pointer.generation,
            "release_hash": rb.new_pointer.release_hash,
            "reason": rb.reason,
        }
        if args.as_json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(
                f"[SUCCEEDED] rollback dataset={args.dataset} run={rb.run_id}: "
                f"restored {rb.new_pointer.release_id} (generation {rb.new_pointer.generation})."
            )
        return rb.exit_code

    if args.command == "acquire-bts":
        from travel_dwh.sources.acquisition import (
            acquire_bts_online,
            format_acquisition_json,
            inspect_local_bts,
        )

        if bool(args.output_file) == bool(args.input_file):
            print(
                "travel-dwh acquire-bts usage error: specify exactly one of --output (online) or --input (local).",
                file=sys.stderr,
            )
            return EXIT_USAGE_OR_CONFIG
        if args.input_file:
            if not args.source_url:
                print(
                    "travel-dwh acquire-bts usage error: --input local inspection requires --source-url.",
                    file=sys.stderr,
                )
                return EXIT_USAGE_OR_CONFIG
            outcome = inspect_local_bts(
                input_path=Path(args.input_file),
                period=args.period,
                variant=args.variant,
                source_url=args.source_url,
                settings=settings,
                original_acquisition_date=args.original_acquisition_date,
            )
        else:
            outcome = acquire_bts_online(
                period=args.period,
                output_path=Path(args.output_file),
                settings=settings,
            )

        if args.as_json:
            print(format_acquisition_json(outcome))
        else:
            stream = sys.stdout if outcome.ok else sys.stderr
            print(f"[{outcome.status}] acquire-bts: {outcome.message}", file=stream)
        return outcome.exit_code

    if args.command == "stage":
        from travel_dwh.batch.stages import execute_scheduled_stage

        try:
            res_stage = execute_scheduled_stage(
                dataset_id=args.dataset,
                run_id=args.run_id,
                step=args.step,
                cutoff_utc=args.cutoff,
                settings=settings,
                batch_id=args.batch,
                fixture_root=Path(args.fixture_root) if args.fixture_root else None,
                manifest_map=Path(args.manifest_map) if args.manifest_map else None,
                mart_strategy=args.mart_strategy,
                renderer=get_default_renderer(),
                output_path=out_path,
            )
        except ConfigError as exc:
            print(f"travel-dwh stage error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        if args.as_json:
            print(json.dumps(res_stage.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res_stage.ok else sys.stderr
            print(
                f"[{res_stage.status}] stage={res_stage.step} run_id={res_stage.run_id}: {res_stage.message}",
                file=stream,
            )
        return res_stage.exit_code

    if args.command == "benchmark":
        from travel_dwh.benchmark import BenchmarkProtocolError, run_benchmark_suite

        if args.repetitions < 1:
            print("travel-dwh benchmark error: --repetitions must be >= 1.", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        try:
            pair_list = [p.strip().upper() for p in str(args.pairs).split(",") if p.strip()]
            res_bench = run_benchmark_suite(
                preset=args.preset,
                seed=args.seed,
                settings=settings,
                repetitions=args.repetitions,
                pairs=pair_list,
                mart_strategy=args.mart_strategy,
                run_id_override=args.run_id,
                keep_workspace=bool(args.keep_workspace),
            )
        except (ConfigError, BenchmarkProtocolError) as exc:
            print(f"travel-dwh benchmark error: {exc}", file=sys.stderr)
            return EXIT_EXECUTION_OR_INTEGRITY if isinstance(exc, BenchmarkProtocolError) else EXIT_USAGE_OR_CONFIG
        if args.as_json:
            print(json.dumps(res_bench.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res_bench.ok else sys.stderr
            print(f"[{'PASS' if res_bench.ok else 'FAIL'}] benchmark: {res_bench.message}", file=stream)
            print(f"  evidence={res_bench.output_dir}", file=stream)
        return res_bench.exit_code

    if args.command == "export":
        from travel_dwh.report.cloud import export_bigquery_package

        try:
            res_exp = export_bigquery_package(
                dataset_id=args.dataset,
                settings=settings,
                output_dir=out_path,
            )
        except ConfigError as exc:
            print(f"travel-dwh export error: {exc}", file=sys.stderr)
            return EXIT_USAGE_OR_CONFIG
        if args.as_json:
            print(json.dumps(res_exp.to_dict(), indent=2, sort_keys=True))
        else:
            stream = sys.stdout if res_exp.ok else sys.stderr
            print(f"[{'PASS' if res_exp.ok else 'FAIL'}] export target={res_exp.target}: {res_exp.message}", file=stream)
            if res_exp.manifest_path:
                print(f"  manifest={res_exp.manifest_path}", file=stream)
        return res_exp.exit_code

    print(
        f"travel-dwh: subcommand '{args.command}' is not implemented.",
        file=sys.stderr,
    )
    return EXIT_USAGE_OR_CONFIG


if __name__ == "__main__":
    raise SystemExit(main())
