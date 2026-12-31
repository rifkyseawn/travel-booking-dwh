"""Explicit BTS public acquisition (online HTTPS + offline local inspection) with companion sealing (docs/sources.md)."""

from __future__ import annotations

import datetime as dt
import http.client
import json
import os
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    ConfigError,
    RuntimeSettings,
)
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, format_utc_timestamp, sha256_file
from travel_dwh.ingest.manifest import atomic_write_json
from travel_dwh.sources.bts import (
    BtsPreflightError,
    BtsPreflightResult,
    companion_path_for,
    load_bts_headers_config,
    preflight_bts_file,
    verify_bts_companion,
)


@dataclass(frozen=True)
class AcquisitionOutcome:
    """Structured result for online BTS acquisition or local BTS inspection."""

    ok: bool
    exit_code: int
    status: str  # ACQUIRED | VERIFIED_REUSE | INSPECTED_LOCAL | FAILED
    output_path: Path
    companion_path: Path | None
    file_sha256: str | None
    companion_sha256: str | None
    message: str
    summary: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "exit_code": self.exit_code,
            "status": self.status,
            "output_path": str(self.output_path),
            "companion_path": str(self.companion_path) if self.companion_path else None,
            "file_sha256": self.file_sha256,
            "companion_sha256": self.companion_sha256,
            "message": self.message,
            "summary": self.summary,
        }


def _validate_target_path(path: Path, repo_root: Path) -> Path:
    """Refuse traversal parts and symlink escape when writing local BTS files."""
    if ".." in path.parts:
        raise ConfigError(f"Path traversal ('..') is forbidden for BTS target path: '{path}'.")
    resolved_parent = path.parent.resolve()
    if path.exists() and path.is_symlink():
        raise ConfigError(f"Refusing to operate on symlink BTS target: '{path}'.")
    return resolved_parent / path.name


def _validate_bts_url(url: str, allowed_hosts: set[str], allowed_schemes: set[str]) -> urllib.parse.ParseResult:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() not in allowed_schemes:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Disallowed URL scheme {parsed.scheme!r}; only {sorted(allowed_schemes)} permitted.",
        )
    host = (parsed.hostname or "").lower()
    if host not in allowed_hosts:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Disallowed acquisition host {host!r}; only {sorted(allowed_hosts)} permitted.",
        )
    return parsed


class _ValidatedRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Validates every redirect hop against the strict BTS HTTPS host allowlist."""

    def __init__(self, allowed_hosts: set[str], allowed_schemes: set[str], chain: list[str]) -> None:
        super().__init__()
        self._allowed_hosts = allowed_hosts
        self._allowed_schemes = allowed_schemes
        self._chain = chain

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        _validate_bts_url(resolved, self._allowed_hosts, self._allowed_schemes)
        self._chain.append(resolved)
        return super().redirect_request(req, fp, code, msg, headers, resolved)


def _build_companion_document(
    *,
    preflight: BtsPreflightResult,
    source_url: str,
    final_url: str | None,
    variant: str,
    period: str,
    access_kind: str,
    accessed_at: dt.datetime,
    last_modified: str | None,
    etag: str | None,
    transport_evidence: dict[str, Any],
    headers_cfg: dict[str, Any],
) -> dict[str, Any]:
    ep_cfg = headers_cfg["official_endpoints"].get(period, {})
    companion: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION_V1,
        "source_url": source_url,
        "final_url": final_url,
        "variant": variant,
        "period": period,
        "access_kind": access_kind,
        "accessed_at_utc": format_utc_timestamp(accessed_at),
        "file_sha256": preflight.file_sha256,
        "bytes": preflight.file_bytes,
        "last_modified": last_modified,
        "etag": etag,
        "members": [
            {
                "name": m.name,
                "compressed_bytes": m.compressed_bytes,
                "expanded_bytes": m.expanded_bytes,
                "crc32": m.crc32,
                "sha256": m.sha256,
                "kind": m.kind,
            }
            for m in preflight.members
        ],
        "original_headers": preflight.original_headers,
        "normalized_map": preflight.normalized_map,
        "header_hash": preflight.header_hash,
        "input_rows": preflight.input_rows,
        "source_scope": {
            "table_id": headers_cfg["table_id"],
            "source_name": headers_cfg["source_name"],
            "period": period,
            "geographies": "US domestic all reporting carriers",
            "required_fields": [f["canonical_source"] for f in headers_cfg["required_fields"]],
            "observed_days_count": len(preflight.observed_days),
            "observed_first_day": preflight.observed_days[0] if preflight.observed_days else None,
            "observed_last_day": preflight.observed_days[-1] if preflight.observed_days else None,
            "unique_flights": preflight.unique_flights,
            "replay_rows": preflight.replay_rows,
            "cancelled_count": preflight.cancelled_count,
            "diverted_count": preflight.diverted_count,
            "eligible_count": preflight.eligible_count,
            "delayed_count": preflight.delayed_count,
            "unknown_delay_count": preflight.unknown_delay_count,
            "has_trailing_empty_header": preflight.has_trailing_empty_header,
        },
        "transport_evidence": transport_evidence,
        "rights_note": dict(headers_cfg["rights_note"]),
        "reference_totals": dict(ep_cfg.get("planning_reference_totals", {"status": "unavailable"})),
    }
    errors = validate_control_record("public_acquisition_companion", companion)
    if errors:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Generated companion failed contract validation: {'; '.join(errors)}",
        )
    return companion


def inspect_local_bts(
    *,
    input_path: Path,
    period: str,
    variant: str,
    source_url: str,
    settings: RuntimeSettings,
    access_kind: str = "LOCAL_RECEIPT",
    original_acquisition_date: str | None = None,
    expected_days_override: Sequence[str] | None = None,
) -> AcquisitionOutcome:
    """Inspect pre-downloaded local BTS bytes offline and seal `<input>.metadata.json`."""
    if variant not in {"PREZIP", "SELECTOR"}:
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            status="FAILED",
            output_path=input_path,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=f"Invalid --variant {variant!r}; expected PREZIP or SELECTOR.",
            summary={},
        )
    if access_kind not in {"LOCAL_RECEIPT", "MANUAL"}:
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            status="FAILED",
            output_path=input_path,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=f"Invalid access_kind {access_kind!r} for local inspection.",
            summary={},
        )

    headers_cfg = load_bts_headers_config(settings.repo_root)
    try:
        target = _validate_target_path(input_path, settings.repo_root)
    except ConfigError as exc:
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            status="FAILED",
            output_path=input_path,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=str(exc),
            summary={},
        )

    try:
        preflight = preflight_bts_file(
            input_path=target,
            period=period,
            variant=variant,
            repo_root=settings.repo_root,
            expected_days_override=expected_days_override,
        )
        now_utc = dt.datetime.now(UTC)
        transport_evidence: dict[str, Any] = {
            "mode": "local_offline_inspection",
            "final_url_reason": "Unavailable in offline local inspection (no HTTP request executed).",
            "declared_source_url": source_url,
            "original_acquisition_date": original_acquisition_date,
            "inspected_at_utc": format_utc_timestamp(now_utc),
        }
        companion_doc = _build_companion_document(
            preflight=preflight,
            source_url=source_url,
            final_url=None,
            variant=variant,
            period=period,
            access_kind=access_kind,
            accessed_at=now_utc,
            last_modified=None,
            etag=None,
            transport_evidence=transport_evidence,
            headers_cfg=headers_cfg,
        )
        comp_path = companion_path_for(target)
        atomic_write_json(comp_path, companion_doc)
        comp_sha = sha256_file(comp_path)
    except BtsPreflightError as exc:
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_CONTRACT_OR_BUSINESS,
            status="FAILED",
            output_path=target,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=str(exc),
            summary={"check_id": exc.check_id, "reason_code": exc.reason_code},
        )

    return AcquisitionOutcome(
        ok=True,
        exit_code=EXIT_OK,
        status="INSPECTED_LOCAL",
        output_path=target,
        companion_path=comp_path,
        file_sha256=preflight.file_sha256,
        companion_sha256=comp_sha,
        message=(
            f"Inspected local BTS {variant} ({period}): {preflight.unique_flights} unique legs, "
            f"{preflight.replay_rows} replays, {len(preflight.observed_days)} days; sealed '{comp_path.name}'."
        ),
        summary=companion_doc["source_scope"],
    )


def acquire_bts_online(
    *,
    period: str,
    output_path: Path,
    settings: RuntimeSettings,
    opener_factory: Callable[[set[str], set[str], list[str]], urllib.request.OpenerDirector] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> AcquisitionOutcome:
    """Download the official BTS Reporting Carrier ZIP over HTTPS with strict caps and companion sealing."""
    headers_cfg = load_bts_headers_config(settings.repo_root)
    if period not in headers_cfg["supported_periods"]:
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            status="FAILED",
            output_path=output_path,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=f"Unsupported BTS period {period!r}; supported: {headers_cfg['supported_periods']}.",
            summary={},
        )

    try:
        target = _validate_target_path(output_path, settings.repo_root)
    except ConfigError as exc:
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            status="FAILED",
            output_path=output_path,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=str(exc),
            summary={},
        )

    comp_path = companion_path_for(target)
    if target.exists():
        if comp_path.is_file():
            try:
                existing_doc, existing_comp_sha = verify_bts_companion(
                    input_path=target,
                    repo_root=settings.repo_root,
                )
                if existing_doc.get("period") == period and existing_doc.get("variant") == "PREZIP":
                    return AcquisitionOutcome(
                        ok=True,
                        exit_code=EXIT_OK,
                        status="VERIFIED_REUSE",
                        output_path=target,
                        companion_path=comp_path,
                        file_sha256=str(existing_doc["file_sha256"]),
                        companion_sha256=existing_comp_sha,
                        message=(
                            f"Verified reuse of existing BTS archive '{target.name}' "
                            f"(sha256={str(existing_doc['file_sha256'])[:12]}...)."
                        ),
                        summary=dict(existing_doc.get("source_scope", {})),
                    )
            except BtsPreflightError as exc:
                return AcquisitionOutcome(
                    ok=False,
                    exit_code=EXIT_CONTRACT_OR_BUSINESS,
                    status="FAILED",
                    output_path=target,
                    companion_path=comp_path,
                    file_sha256=None,
                    companion_sha256=None,
                    message=f"Existing target '{target.name}' failed companion verification: {exc}",
                    summary={},
                )
        return AcquisitionOutcome(
            ok=False,
            exit_code=EXIT_CONTRACT_OR_BUSINESS,
            status="FAILED",
            output_path=target,
            companion_path=None,
            file_sha256=None,
            companion_sha256=None,
            message=(
                f"Refusing to overwrite unrelated existing target '{target}' without a verified companion. "
                "Choose a new named output path or inspect local bytes explicitly with --input."
            ),
            summary={},
        )

    ep = headers_cfg["official_endpoints"][period]
    source_url = str(ep["prezip_url"])
    tp = headers_cfg["transport_policy"]
    allowed_hosts = {str(h).lower() for h in tp["allowed_hosts"]}
    allowed_schemes = {str(s).lower() for s in tp["allowed_schemes"]}
    timeout_sec = float(tp["timeout_seconds"])
    max_attempts = int(tp["max_attempts"])
    chunk_bytes = int(tp["chunk_bytes"])
    max_retry_after = float(tp["max_retry_after_seconds"])
    max_comp_bytes = int(headers_cfg["archive_limits"]["max_compressed_bytes"])

    _validate_bts_url(source_url, allowed_hosts, allowed_schemes)
    target.parent.mkdir(parents=True, exist_ok=True)
    part_path = target.parent / f".{target.name}.{os.getpid()}.part"

    last_error = ""
    last_exit = EXIT_TRANSIENT_OR_LOCK
    attempt_history: list[dict[str, Any]] = []

    for attempt in range(1, max_attempts + 1):
        redirect_chain: list[str] = [source_url]
        if part_path.exists():
            part_path.unlink()

        if opener_factory is not None:
            opener = opener_factory(allowed_hosts, allowed_schemes, redirect_chain)
        else:
            ssl_ctx = ssl.create_default_context()
            opener = urllib.request.build_opener(
                urllib.request.HTTPSHandler(context=ssl_ctx),
                _ValidatedRedirectHandler(allowed_hosts, allowed_schemes, redirect_chain),
            )

        req = urllib.request.Request(
            source_url,
            headers={
                "Accept-Encoding": "identity",
                "User-Agent": "travel-dwh-acquire-bts/1.0",
            },
            method="GET",
        )
        try:
            with opener.open(req, timeout=timeout_sec) as resp:
                status_code = getattr(resp, "status", None) or resp.getcode()
                final_url = resp.geturl()
                _validate_bts_url(final_url, allowed_hosts, allowed_schemes)
                if status_code != 200:
                    return AcquisitionOutcome(
                        ok=False,
                        exit_code=EXIT_CONTRACT_OR_BUSINESS,
                        status="FAILED",
                        output_path=target,
                        companion_path=None,
                        file_sha256=None,
                        companion_sha256=None,
                        message=f"Expected HTTP 200 for full BTS GET, received HTTP {status_code}.",
                        summary={"http_status": status_code, "attempts": attempt_history},
                    )
                resp_headers = resp.headers
                content_length_hdr = resp_headers.get("Content-Length")
                expected_len: int | None = None
                if content_length_hdr is not None:
                    try:
                        expected_len = int(content_length_hdr.strip())
                    except ValueError:
                        return AcquisitionOutcome(
                            ok=False,
                            exit_code=EXIT_CONTRACT_OR_BUSINESS,
                            status="FAILED",
                            output_path=target,
                            companion_path=None,
                            file_sha256=None,
                            companion_sha256=None,
                            message=f"Malformed Content-Length header: {content_length_hdr!r}.",
                            summary={},
                        )
                    if expected_len <= 0 or expected_len > max_comp_bytes:
                        return AcquisitionOutcome(
                            ok=False,
                            exit_code=EXIT_CONTRACT_OR_BUSINESS,
                            status="FAILED",
                            output_path=target,
                            companion_path=None,
                            file_sha256=None,
                            companion_sha256=None,
                            message=f"Content-Length ({expected_len}) outside allowed range (1..{max_comp_bytes}).",
                            summary={},
                        )

                written = 0
                with part_path.open("wb") as out_h:
                    while True:
                        chunk = resp.read(chunk_bytes)
                        if not chunk:
                            break
                        written += len(chunk)
                        if written > max_comp_bytes:
                            raise BtsPreflightError(
                                "T01.bts_provenance",
                                "SCHEMA_INVALID",
                                f"Downloaded stream exceeded 100 MiB compressed cap ({max_comp_bytes} bytes).",
                            )
                        out_h.write(chunk)
                    out_h.flush()
                    os.fsync(out_h.fileno())

                if expected_len is not None and written != expected_len:
                    raise TimeoutError(
                        f"Truncated transfer: received {written} bytes vs Content-Length {expected_len}."
                    )

                last_modified = resp_headers.get("Last-Modified")
                etag = resp_headers.get("ETag")
                content_type = resp_headers.get("Content-Type")

            # Validate full ZIP archive, CRC32 to EOF, headers, rows, and 31-day calendar BEFORE commit!
            preflight = preflight_bts_file(
                input_path=part_path,
                period=period,
                variant="PREZIP",
                repo_root=settings.repo_root,
            )
            now_utc = dt.datetime.now(UTC)
            transport_evidence = {
                "http_status": 200,
                "redirect_chain": redirect_chain,
                "content_length": expected_len,
                "received_bytes": written,
                "content_type": content_type,
                "attempts": attempt,
                "transfer_encoding": "identity",
            }
            companion_doc = _build_companion_document(
                preflight=preflight,
                source_url=source_url,
                final_url=final_url,
                variant="PREZIP",
                period=period,
                access_kind="AUTOMATED",
                accessed_at=now_utc,
                last_modified=last_modified,
                etag=etag,
                transport_evidence=transport_evidence,
                headers_cfg=headers_cfg,
            )
            os.replace(part_path, target)
            atomic_write_json(comp_path, companion_doc)
            comp_sha = sha256_file(comp_path)
            return AcquisitionOutcome(
                ok=True,
                exit_code=EXIT_OK,
                status="ACQUIRED",
                output_path=target,
                companion_path=comp_path,
                file_sha256=preflight.file_sha256,
                companion_sha256=comp_sha,
                message=(
                    f"Acquired & verified BTS PREZIP ({period}): {preflight.unique_flights} unique legs, "
                    f"{preflight.file_bytes} bytes, sha256={preflight.file_sha256[:12]}..., "
                    f"companion='{comp_path.name}'."
                ),
                summary=companion_doc["source_scope"],
            )

        except BtsPreflightError as exc:
            if part_path.exists():
                part_path.unlink()
            return AcquisitionOutcome(
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                status="FAILED",
                output_path=target,
                companion_path=None,
                file_sha256=None,
                companion_sha256=None,
                message=str(exc),
                summary={"check_id": exc.check_id, "reason_code": exc.reason_code, "attempts": attempt},
            )

        except urllib.error.HTTPError as exc:
            if part_path.exists():
                part_path.unlink()
            code = int(exc.code)
            attempt_history.append({"attempt": attempt, "http_status": code, "reason": str(exc.reason)})
            if code in {429} or 500 <= code <= 599:
                last_error = f"Transient HTTP {code} from BTS endpoint: {exc.reason}"
                last_exit = EXIT_TRANSIENT_OR_LOCK
                if attempt < max_attempts:
                    retry_after_raw = exc.headers.get("Retry-After") if exc.headers else None
                    delay = 2.0 * attempt
                    if retry_after_raw and retry_after_raw.strip().isdigit():
                        delay = min(float(int(retry_after_raw.strip())), max_retry_after)
                    sleep_fn(delay)
                    continue
                break
            # Immediate stop on 401/403/404 and other non-retryable client errors.
            return AcquisitionOutcome(
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                status="FAILED",
                output_path=target,
                companion_path=None,
                file_sha256=None,
                companion_sha256=None,
                message=f"Non-retryable HTTP {code} from BTS endpoint: {exc.reason}",
                summary={"http_status": code, "attempts": attempt_history},
            )

        except (urllib.error.URLError, TimeoutError, http.client.HTTPException, OSError) as exc:
            if part_path.exists():
                part_path.unlink()
            last_error = f"Network/transport error on attempt {attempt}/{max_attempts}: {exc}"
            last_exit = EXIT_TRANSIENT_OR_LOCK
            attempt_history.append({"attempt": attempt, "error": str(exc)})
            if attempt < max_attempts:
                sleep_fn(2.0 * attempt)
                continue
            break

    if part_path.exists():
        part_path.unlink()
    return AcquisitionOutcome(
        ok=False,
        exit_code=last_exit or EXIT_EXECUTION_OR_INTEGRITY,
        status="FAILED",
        output_path=target,
        companion_path=None,
        file_sha256=None,
        companion_sha256=None,
        message=f"BTS online acquisition failed after {max_attempts} attempt(s): {last_error}",
        summary={"attempts": attempt_history},
    )


def format_acquisition_json(outcome: AcquisitionOutcome) -> str:
    return json.dumps(outcome.to_dict(), indent=2, sort_keys=True)
