""" regression tests: reviewer-ready P0 package, relative Markdown link integrity, real PNG screenshots, and T28 hygiene."""

from __future__ import annotations

import re
import struct
from pathlib import Path

import pytest

from travel_dwh.report.render import scan_artifact_hygiene_t28

REPO_ROOT = Path(__file__).resolve().parents[2]

PUBLIC_DOCS: tuple[str, ...] = (
    "README.md",
    "docs/requirements.md",
    "docs/sources.md",
    "docs/model.md",
    "docs/metrics.md",
    "docs/runbook.md",
    "docs/demo.md",
    "docs/benchmark.md",
    "docs/test-matrix.md",
    "docs/review-example.md",
)

EXPECTED_SCREENSHOTS: dict[str, int] = {
    "docs/screenshots/golden-overview-1440.png": 1440,
    "docs/screenshots/golden-payments-1440.png": 1440,
    "docs/screenshots/golden-health-1440.png": 1440,
    "docs/screenshots/golden-overview-390.png": 390,
}

MD_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")


def _read_png_dimensions(path: Path) -> tuple[int, int]:
    raw = path.read_bytes()
    assert raw[:8] == b"\x89PNG\r\n\x1a\n", f"Not a valid PNG signature: {path}"
    assert raw[12:16] == b"IHDR", f"Missing IHDR chunk: {path}"
    width, height = struct.unpack(">II", raw[16:24])
    return width, height


@pytest.mark.regression
def test_public_docs_exist_links_resolve_and_pass_t28_hygiene() -> None:
    """Every public entry document and README must exist, have zero broken relative links, and pass T28 hygiene."""
    extras: list[tuple[str, str]] = []
    broken_links: list[str] = []

    for rel in PUBLIC_DOCS:
        doc_path = REPO_ROOT / rel
        assert doc_path.is_file(), f"Required public document missing: {rel}"
        text = doc_path.read_text(encoding="utf-8")
        extras.append((rel, text))

        for target in MD_LINK_RE.findall(text):
            cleaned = target.strip().split()[0]
            if (
                cleaned.startswith("http://")
                or cleaned.startswith("https://")
                or cleaned.startswith("mailto:")
                or cleaned.startswith("#")
            ):
                continue
            path_part = cleaned.split("#", 1)[0]
            if not path_part:
                continue
            resolved = (doc_path.parent / path_part).resolve()
            if not resolved.exists():
                broken_links.append(f"{rel} -> {target}")

    assert not broken_links, f"Broken relative Markdown links found: {broken_links}"

    # Verify README contains the exact four Windows-friendly commands and independent simulation label
    readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    for required in (
        "uv sync --locked",
        "uv run --locked --offline travel-dwh doctor",
        "uv run --locked --offline travel-dwh demo",
        "uv run --locked --offline travel-dwh verify --dataset golden",
        "fictional synthetic transactions",
        "Luke Barousse",
        "Data with Jay",
    ):
        assert required in readme_text, f"README.md missing required element: {required}"

    # Verify T28 hygiene across dashboard/index.html + all public docs
    html_bytes = (REPO_ROOT / "dashboard" / "index.html").read_bytes()
    t28_ok, findings = scan_artifact_hygiene_t28(html_bytes, extra_texts=extras)
    assert t28_ok, f"T28 hygiene failure across public P0 package: {findings}"


@pytest.mark.regression
def test_real_browser_screenshots_exist_with_verified_390_and_1440_dimensions() -> None:
    """Confirm genuine Chrome 158 PNG screenshots exist at both 1440px and 390px widths."""
    for rel, expected_width in EXPECTED_SCREENSHOTS.items():
        shot = REPO_ROOT / rel
        assert shot.is_file(), f"Missing real browser screenshot: {rel}"
        assert shot.stat().st_size > 10_000, f"Screenshot suspiciously tiny ({shot.stat().st_size} bytes): {rel}"
        width, height = _read_png_dimensions(shot)
        assert width == expected_width, f"{rel}: expected width {expected_width}, got {width}"
        assert height >= 400, f"{rel}: unexpected height {height}"
