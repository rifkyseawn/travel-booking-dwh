""" regression tests: T01-T28 test matrix coverage, CI workflow validation, offline enforcement, and T28 hygiene."""

from __future__ import annotations

import ast
import re
import shutil
import socket
from pathlib import Path

import pytest
import yaml

from travel_dwh.checks.raw import compute_raw_controls_from_directories
from travel_dwh.config import resolve_settings
from travel_dwh.doctor import run_doctor
from travel_dwh.report.render import scan_artifact_hygiene_t28

REPO_ROOT = Path(__file__).resolve().parents[2]


def _discover_pytest_nodes(tests_root: Path) -> set[str]:
    """Discover all test_<name> node IDs under tests/ via AST without invoking nested pytest."""
    nodes: set[str] = set()
    for py_file in sorted(tests_root.rglob("test_*.py")):
        rel = py_file.relative_to(REPO_ROOT).as_posix()
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for stmt in tree.body:
            if isinstance(stmt, ast.FunctionDef) and stmt.name.startswith("test_"):
                nodes.add(f"{rel}::{stmt.name}")
            elif isinstance(stmt, ast.ClassDef) and stmt.name.startswith("Test"):
                for method in stmt.body:
                    if isinstance(method, ast.FunctionDef) and method.name.startswith("test_"):
                        nodes.add(f"{rel}::{stmt.name}::{method.name}")
    return nodes


@pytest.mark.regression
def test_test_matrix_maps_all_t01_to_t28_to_real_collected_nodes() -> None:
    """Every control ID T01-T28 must appear in docs/test-matrix.md and reference real existing test nodes."""
    matrix_path = REPO_ROOT / "docs" / "test-matrix.md"
    assert matrix_path.is_file(), "docs/test-matrix.md is required for this package."
    content = matrix_path.read_text(encoding="utf-8")

    discovered = _discover_pytest_nodes(REPO_ROOT / "tests")
    assert len(discovered) >= 70, f"Expected >= 70 collected tests across P0 suites, found {len(discovered)}."

    row_by_id: dict[str, str] = {}
    for line in content.splitlines():
        m = re.match(r"^\|\s*\*\*(T\d{2})\*\*\s*\|(.*)$", line)
        if m:
            row_by_id[m.group(1)] = line

    expected_ids = [f"T{i:02d}" for i in range(1, 29)]
    missing_ids = [tid for tid in expected_ids if tid not in row_by_id]
    assert not missing_ids, f"Missing control IDs in docs/test-matrix.md: {missing_ids}"

    node_pattern = re.compile(r"`(tests/[A-Za-z0-9_./-]+::test_[A-Za-z0-9_]+)`")
    dbt_sql_pattern = re.compile(r"`(warehouse/tests/test_[A-Za-z0-9_]+\.sql)`")

    for tid in expected_ids:
        row = row_by_id[tid]
        referenced_nodes = node_pattern.findall(row)
        assert referenced_nodes, f"{tid} has no mapped pytest node ID in docs/test-matrix.md."
        for node in referenced_nodes:
            assert node in discovered, f"{tid} references nonexistent pytest node: {node}"
        for dbt_rel in dbt_sql_pattern.findall(row):
            assert (REPO_ROOT / dbt_rel).is_file(), f"{tid} references missing dbt singular test: {dbt_rel}"

    # Verify all 8 source readiness subchecks are documented
    for subcheck in (
        "T01.bts_provenance",
        "T04.leg_identity",
        "T14.flight_population",
        "T17.coverage",
        "T20.delivery",
        "T21.generator",
        "T25.period",
        "T28.provenance",
    ):
        assert subcheck in content, f"Missing source readiness subcheck {subcheck} in docs/test-matrix.md."


@pytest.mark.regression
def test_ci_workflow_schema_security_matrix_and_offline_gates() -> None:
    """Validate .github/workflows/ci.yml structure, least-privilege permissions, SHA pinning, and offline commands."""
    wf_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    assert wf_path.is_file(), ".github/workflows/ci.yml is required for this package."
    raw_text = wf_path.read_text(encoding="utf-8")
    doc = yaml.safe_load(raw_text)
    assert isinstance(doc, dict)

    # PyYAML 1.1 loads bare `on:` as boolean True
    triggers = doc.get("on", doc.get(True))
    assert isinstance(triggers, dict)
    assert "push" in triggers and "pull_request" in triggers
    assert "pull_request_target" not in triggers, "Privileged pull_request_target is forbidden."

    assert doc.get("permissions") == {"contents": "read"}, "CI must use strictly read-only contents permission."
    assert "concurrency" in doc and doc["concurrency"].get("cancel-in-progress") is True

    # Global offline / no-telemetry env
    env = doc.get("env") or {}
    assert env.get("UV_LOCKED") == "1"
    assert env.get("UV_PYTHON_DOWNLOADS") == "never"
    assert env.get("DBT_SEND_ANONYMOUS_USAGE_STATS") == "false"
    assert env.get("DBT_VERSION_CHECK") == "false"

    # Zero secrets or BTS acquisition in default CI
    assert "secrets." not in raw_text, "Default P0 CI must never reference repository secrets."
    assert "acquire-bts" not in raw_text, "Default P0 CI must never trigger online BTS acquisition."

    jobs = doc.get("jobs") or {}
    assert "p0-gate" in jobs
    job = jobs["p0-gate"]
    assert isinstance(job.get("timeout-minutes"), int) and 5 <= job["timeout-minutes"] <= 60

    matrix_os = job.get("strategy", {}).get("matrix", {}).get("os", [])
    assert set(matrix_os) == {"ubuntu-latest", "windows-latest"}

    steps = job.get("steps") or []
    sha_pin = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}$")
    upload_idx = -1
    t28_idx = -1
    for idx, step in enumerate(steps):
        uses = step.get("uses")
        if uses:
            assert sha_pin.match(uses), f"Action must be commit-pinned to a 40-char SHA: {uses}"
            if uses.startswith("actions/upload-artifact@"):
                upload_idx = idx
                assert step.get("with", {}).get("retention-days") == 7
        run_script = step.get("run") or ""
        if "scan_artifact_hygiene_t28" in run_script:
            t28_idx = idx

    assert t28_idx != -1, "CI workflow must execute T28 artifact hygiene scan before upload."
    assert upload_idx > t28_idx, "Artifact upload must occur strictly after T28 hygiene gate."

    for required_cmd in (
        "uv sync --locked",
        "ruff check .",
        "pytest -q --junitxml=",
        "--locked --offline travel-dwh",
        "verify --dataset golden --compare-full",
        "backfill --dataset golden --from 2025-01-01 --to 2025-01-10",
        "report --dataset golden",
        "run --mode synthetic --preset small --seed 42 --dataset syn42",
        "verify --dataset syn42 --compare-full",
    ):
        assert required_cmd in raw_text, f"CI workflow missing required P0 gate command: {required_cmd}"


@pytest.mark.regression
def test_offline_enforcement_hygiene_and_mutated_control_rejection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prove offline execution blocks all network sockets, published artifacts pass T28, and a 1-cent mutation fails."""

    def _forbid_network(*args: object, **kwargs: object) -> object:
        raise AssertionError(f"Unexpected outbound network call in offline P0 path: {args} {kwargs}")

    monkeypatch.setattr(socket, "create_connection", _forbid_network)

    # 1) Offline doctor succeeds with sockets disabled
    settings = resolve_settings(
        repo_root=REPO_ROOT,
        cli_overrides={"data_root": str(tmp_path / "offline root")},
    )
    doc_rep = run_doctor(settings)
    assert doc_rep.exit_code == 0, f"Doctor failed offline: {doc_rep.format_text()}"

    # 2) Published repo artifacts (dashboard/index.html + docs/review-example.md + docs/test-matrix.md) pass T28
    dashboard_path = REPO_ROOT / "dashboard" / "index.html"
    review_path = REPO_ROOT / "docs" / "review-example.md"
    matrix_path = REPO_ROOT / "docs" / "test-matrix.md"
    assert dashboard_path.is_file(), "dashboard/index.html must exist after /."
    assert review_path.is_file(), "docs/review-example.md must exist after publication."

    t28_ok, findings = scan_artifact_hygiene_t28(
        dashboard_path.read_bytes(),
        extra_texts=[
            ("docs/review-example.md", review_path.read_text(encoding="utf-8")),
            ("docs/test-matrix.md", matrix_path.read_text(encoding="utf-8")),
        ],
    )
    assert t28_ok, f"Published P0 artifacts failed T28 hygiene scan: {findings}"

    # 3) Mutated control proof: altering a single payment captured_cents by 1 cent fails T08/T16 independent controls
    mutated = tmp_path / "mutated_golden"
    shutil.copytree(REPO_ROOT / "tests" / "fixtures" / "golden" / "A", mutated / "A")
    pay_csv = mutated / "A" / "payments.csv"
    text = pay_csv.read_text(encoding="utf-8")
    assert "P2,B1,CARD,2025-01-01T09:02:00Z,SUCCEEDED,10000,10000" in text
    pay_csv.write_text(
        text.replace(
            "P2,B1,CARD,2025-01-01T09:02:00Z,SUCCEEDED,10000,10000",
            "P2,B1,CARD,2025-01-01T09:02:00Z,SUCCEEDED,10000,9999",
            1,
        ),
        encoding="utf-8",
    )
    report = compute_raw_controls_from_directories([("A", mutated / "A")])
    assert not report.ok, "1-cent capture mutation must fail independent raw controls."
    assert any(f.reason_code == "CAPTURE_INVALID" and f.key == "P2" for f in report.findings)
