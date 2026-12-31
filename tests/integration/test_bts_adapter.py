"""Integration tests: BTS Reporting Carrier adapter, authored ZZ fixture, negative mutations, and mocked HTTP acquisition."""

from __future__ import annotations

import datetime as dt
import io
import json
import urllib.error
import urllib.request
import zipfile
from email.message import Message
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.backfill import verify_active_release
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    resolve_settings,
)
from travel_dwh.sources.acquisition import acquire_bts_online, inspect_local_bts
from travel_dwh.sources.bts import (
    BtsPreflightError,
    companion_path_for,
    preflight_bts_file,
    run_bts_sequence,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
BTS_FIXTURE_DIR = REPO_ROOT / "tests" / "fixtures" / "bts"
MINI_ZIP = BTS_FIXTURE_DIR / "bts_mini_zz.zip"
MINI_CSV = BTS_FIXTURE_DIR / "bts_mini_zz.csv"
OFFICIAL_URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_1.zip"
)


def _write_csv_zip(zip_path: Path, csv_text: str, *, member_name: str = "bts_test.csv", add_bom: bool = True) -> None:
    payload = ("\ufeff" + csv_text if add_bom else csv_text).encode("utf-8")
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, payload)
        zf.writestr("readme.html", b"<html><body>Authored synthetic BTS adapter fixture README</body></html>")


@pytest.mark.bts
def test_authored_zz_fixture_preflight_companion_and_full_bts_linked_pipeline(tmp_path: Path) -> None:
    """Validate committed 2-day carrier ZZ fixture end-to-end with BTS_FIXTURE label and full T22 parity."""
    assert MINI_ZIP.is_file() and MINI_CSV.is_file(), "Committed authored BTS fixture files must exist."

    # 1) Production 31-day enforcement MUST reject the 2-day fixture when expected_days_override is omitted!
    with pytest.raises(BtsPreflightError) as exc_prod:
        preflight_bts_file(input_path=MINI_ZIP, period="2025-01", variant="PREZIP", repo_root=REPO_ROOT)
    assert exc_prod.value.check_id == "T25.period"
    assert exc_prod.value.reason_code == "FEED_MISSING"

    # 2) Copy fixture into disposable inbox and inspect locally with explicit test-only 2-day calendar.
    inbox = tmp_path / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    zip_copy = inbox / "bts_mini_zz.zip"
    zip_copy.write_bytes(MINI_ZIP.read_bytes())

    settings = resolve_settings(
        repo_root=REPO_ROOT,
        cli_overrides={"data_root": str(tmp_path / "bts var")},
    )
    insp = inspect_local_bts(
        input_path=zip_copy,
        period="2025-01",
        variant="PREZIP",
        source_url=OFFICIAL_URL,
        settings=settings,
        expected_days_override=("2025-01-01", "2025-01-02"),
    )
    assert insp.ok and insp.status == "INSPECTED_LOCAL", insp.message
    comp_path = companion_path_for(zip_copy)
    assert comp_path.is_file()
    comp_doc = json.loads(comp_path.read_text(encoding="utf-8"))
    assert comp_doc["access_kind"] == "LOCAL_RECEIPT"
    assert comp_doc["final_url"] is None
    assert comp_doc["source_scope"]["unique_flights"] == 9
    assert comp_doc["source_scope"]["replay_rows"] == 1
    assert comp_doc["source_scope"]["cancelled_count"] == 1
    assert comp_doc["source_scope"]["diverted_count"] == 1
    assert comp_doc["source_scope"]["unknown_delay_count"] == 1
    assert comp_doc["source_scope"]["eligible_count"] == 6
    assert comp_doc["source_scope"]["delayed_count"] == 2
    assert comp_doc["source_scope"]["has_trailing_empty_header"] is True
    assert len(comp_doc["members"]) == 2  # CSV + inert readme.html

    # Verify parsed edge cases directly: leading zeros, 0030, padded 0055, 2400, -5, 14, 15, null!
    pf = preflight_bts_file(
        input_path=zip_copy,
        period="2025-01",
        variant="PREZIP",
        repo_root=REPO_ROOT,
        expected_days_override=("2025-01-01", "2025-01-02"),
    )
    dep_times = {f.scheduled_dep_hhmm for f in pf.flights}
    assert {"0030", "0055", "2400"}.issubset(dep_times)
    flight_nos = {f.flight_no for f in pf.flights}
    assert "0042" in flight_nos
    delays = {f.arr_delay_min for f in pf.flights}
    assert {-5, 14, 15, None}.issubset(delays)

    # 3) Run full BTS-linked sim-v2 A -> B pipeline under explicit BTS_FIXTURE label!
    res = run_bts_sequence(
        dataset_id="btsfixzz",
        input_path=zip_copy,
        preset="small",
        seed=42,
        settings=settings,
        flight_source_system="BTS_FIXTURE",
        expected_days_override=("2025-01-01", "2025-01-02"),
        booking_target_override=40,
        customer_pool_override=12,
        promo_pool_override=4,
    )
    assert res.ok and res.exit_code == EXIT_OK, res.message
    assert res.active_release_id is not None

    # Inspect published DuckDB: 9 flights preserved, highest flight_id unbooked, BTS_FIXTURE vs SIMULATOR labels!
    ds_dir = settings.dataset_dir("btsfixzz")
    rel_db = ds_dir / "releases" / res.active_release_id / "warehouse.duckdb"
    con = duckdb.connect(str(rel_db), read_only=True)
    try:
        flt_cnt = con.execute("SELECT COUNT(*) FROM facts.fact_flight_operations").fetchone()[0]
        assert flt_cnt == 9
        src_flt = {r[0] for r in con.execute("SELECT DISTINCT source_system FROM staging.src_flights").fetchall()}
        src_bkg = {r[0] for r in con.execute("SELECT DISTINCT source_system FROM staging.src_bookings").fetchall()}
        assert src_flt == {"BTS_FIXTURE"}
        assert src_bkg == {"SIMULATOR"}
        unbooked_id = max(f.flight_id for f in pf.flights)
        unbooked_bkgs = con.execute(
            "SELECT COUNT(*) FROM facts.fact_bookings WHERE flight_id = ?", [unbooked_id]
        ).fetchone()[0]
        assert unbooked_bkgs == 0, "Highest binary flight_id must remain unbooked control leg."
    finally:
        con.close()

    # Verify B flight manifest is empty and references the baseline companion acquisition_hash!
    b_flt_man = json.loads((ds_dir / "manifests" / "B" / "flights.json").read_text(encoding="utf-8"))
    assert b_flt_man["rows"] == 0
    assert b_flt_man["source_system"] == "BTS_FIXTURE"
    assert b_flt_man["acquisition_hash"] == insp.companion_sha256

    # Verify full-rebuild T22 parity passes cleanly!
    ver = verify_active_release(dataset_id="btsfixzz", settings=settings, compare_full=True)
    assert ver.ok and ver.compare_full, ver.message


@pytest.mark.bts
def test_bts_negative_mutations_and_corrupt_archives_rejected(tmp_path: Path) -> None:
    """Exercise every negative BTS mutation from docs/sources.md: alias collision, edited dup, wrong month, unnamed col, bad flags, unsafe ZIP, corrupt CRC, HTML, missing companion."""
    base_csv = MINI_CSV.read_text(encoding="utf-8-sig")
    two_days = ("2025-01-01", "2025-01-02")

    # 1) Alias collision (Reporting_Airline + REPORTING_AIRLINE)
    p_alias = tmp_path / "alias_collision.csv"
    lines = base_csv.splitlines()
    lines[0] = "Reporting_Airline," + lines[0]
    for i in range(1, len(lines)):
        lines[i] = "ZZ," + lines[i]
    p_alias.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(BtsPreflightError) as e1:
        preflight_bts_file(input_path=p_alias, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)
    assert "Alias collision" in str(e1.value)

    # 2) Edited duplicate (same 6-field leg tuple, altered extra column Tail_Number -> T04.leg_identity)
    p_dup = tmp_path / "edited_dup.csv"
    dup_lines = base_csv.splitlines()
    edited = dup_lines[1].replace("N101ZZ", "N999ZZ")
    assert edited != dup_lines[1]
    dup_lines.append(edited)
    p_dup.write_text("\n".join(dup_lines) + "\n", encoding="utf-8")
    with pytest.raises(BtsPreflightError) as e2:
        preflight_bts_file(input_path=p_dup, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)
    assert e2.value.check_id == "T04.leg_identity" and e2.value.reason_code == "KEY_CONFLICT"

    # 3) Wrong month (2025-02-01)
    p_month = tmp_path / "wrong_month.csv"
    p_month.write_text(base_csv.replace("2025-01-02", "2025-02-01", 1), encoding="utf-8")
    with pytest.raises(BtsPreflightError) as e3:
        preflight_bts_file(input_path=p_month, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)
    assert e3.value.check_id == "T25.period"

    # 4) Nonempty unnamed trailing column
    p_trail = tmp_path / "nonempty_trailing.csv"
    t_lines = base_csv.splitlines()
    t_lines[1] = t_lines[1] + "LEAKED"
    p_trail.write_text("\n".join(t_lines) + "\n", encoding="utf-8")
    with pytest.raises(BtsPreflightError) as e4:
        preflight_bts_file(input_path=p_trail, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)
    assert "Trailing unnamed column" in str(e4.value)

    # 5) Invalid binary indicator (0.50) and fractional delay (15.25)
    p_flag = tmp_path / "bad_flag.csv"
    p_flag.write_text(base_csv.replace(",0.00,0.00,-5.00,", ",0.50,0.00,-5.00,", 1), encoding="utf-8")
    with pytest.raises(BtsPreflightError):
        preflight_bts_file(input_path=p_flag, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)

    p_frac = tmp_path / "frac_delay.csv"
    p_frac.write_text(base_csv.replace(",15.00,1.00,", ",15.25,1.00,", 1), encoding="utf-8")
    with pytest.raises(BtsPreflightError):
        preflight_bts_file(input_path=p_frac, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)

    # 6) Unsafe ZIP member path (../escape.csv)
    p_unsafe = tmp_path / "unsafe.zip"
    _write_csv_zip(p_unsafe, base_csv, member_name="../escape.csv")
    with pytest.raises(BtsPreflightError) as e6:
        preflight_bts_file(input_path=p_unsafe, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)
    assert "Unsafe ZIP member" in str(e6.value)

    # 7) Corrupt ZIP CRC / truncated ZIP
    p_corrupt = tmp_path / "corrupt.zip"
    raw_zip = bytearray(MINI_ZIP.read_bytes())
    raw_zip[len(raw_zip) // 2] ^= 0xFF
    p_corrupt.write_bytes(bytes(raw_zip))
    with pytest.raises(BtsPreflightError):
        preflight_bts_file(input_path=p_corrupt, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)

    p_trunc = tmp_path / "truncated.zip"
    p_trunc.write_bytes(MINI_ZIP.read_bytes()[:40])
    with pytest.raises(BtsPreflightError):
        preflight_bts_file(input_path=p_trunc, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)

    # 8) HTML response disguised as ZIP
    p_html = tmp_path / "error.zip"
    p_html.write_text("<!DOCTYPE html><html><body>503 Service Unavailable</body></html>", encoding="utf-8")
    with pytest.raises(BtsPreflightError) as e8:
        preflight_bts_file(input_path=p_html, period="2025-01", expected_days_override=two_days, repo_root=REPO_ROOT)
    assert "HTML markup" in str(e8.value)

    # 9) Missing input and missing companion in run_bts_sequence
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var")})
    res_missing = run_bts_sequence(
        dataset_id="btsmissing",
        input_path=tmp_path / "does_not_exist.zip",
        settings=settings,
    )
    assert not res_missing.ok and res_missing.exit_code == EXIT_CONTRACT_OR_BUSINESS

    bare_copy = tmp_path / "no_companion.zip"
    bare_copy.write_bytes(MINI_ZIP.read_bytes())
    res_nocomp = run_bts_sequence(dataset_id="btsnocomp", input_path=bare_copy, settings=settings)
    assert not res_nocomp.ok and res_nocomp.exit_code == EXIT_CONTRACT_OR_BUSINESS
    assert "companion" in res_nocomp.message.lower()


@pytest.mark.bts
def test_mocked_http_acquisition_retries_blocks_bad_redirect_and_verifies_reuse(tmp_path: Path) -> None:
    """Verify online acquire-bts error handling without live network calls (404, 503 retries, bad redirect, HTML 200, and verified reuse)."""
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var")})
    sleeps: list[float] = []

    class _FakeResp(io.BytesIO):
        def __init__(self, body: bytes, *, status: int = 200, url: str = OFFICIAL_URL, headers: dict[str, str] | None = None):
            super().__init__(body)
            self.status = status
            self._url = url
            msg = Message()
            for k, v in (headers or {}).items():
                msg[k] = v
            self.headers = msg

        def getcode(self) -> int:
            return self.status

        def geturl(self) -> str:
            return self._url

        def __enter__(self) -> _FakeResp:
            return self

        def __exit__(self, *args: object) -> None:
            self.close()

    # 1) HTTP 404 stops immediately at 1 attempt (deterministic exit 3)
    calls_404 = []

    class _Opener404:
        def open(self, req: urllib.request.Request, timeout: float = 30.0) -> object:
            calls_404.append(req.full_url)
            raise urllib.error.HTTPError(req.full_url, 404, "Not Found", Message(), None)

    out_404 = acquire_bts_online(
        period="2025-01",
        output_path=tmp_path / "out404.zip",
        settings=settings,
        opener_factory=lambda h, s, c: _Opener404(),  # type: ignore[return-value]
        sleep_fn=sleeps.append,
    )
    assert not out_404.ok and out_404.exit_code == EXIT_CONTRACT_OR_BUSINESS
    assert len(calls_404) == 1

    # 2) HTTP 503 retries 3 times then returns transient exit 4
    calls_503 = []

    class _Opener503:
        def open(self, req: urllib.request.Request, timeout: float = 30.0) -> object:
            calls_503.append(req.full_url)
            hdrs = Message()
            hdrs["Retry-After"] = "1"
            raise urllib.error.HTTPError(req.full_url, 503, "Service Unavailable", hdrs, None)

    out_503 = acquire_bts_online(
        period="2025-01",
        output_path=tmp_path / "out503.zip",
        settings=settings,
        opener_factory=lambda h, s, c: _Opener503(),  # type: ignore[return-value]
        sleep_fn=sleeps.append,
    )
    assert not out_503.ok and out_503.exit_code == EXIT_TRANSIENT_OR_LOCK
    assert len(calls_503) == 3

    # 3) Unexpected redirect to off-domain host blocked immediately!
    class _OpenerEvilRedirect:
        def open(self, req: urllib.request.Request, timeout: float = 30.0) -> object:
            return _FakeResp(b"PK\x03\x04", url="https://evil.example.com/bts.zip")

    out_evil = acquire_bts_online(
        period="2025-01",
        output_path=tmp_path / "outevil.zip",
        settings=settings,
        opener_factory=lambda h, s, c: _OpenerEvilRedirect(),  # type: ignore[return-value]
        sleep_fn=sleeps.append,
    )
    assert not out_evil.ok and out_evil.exit_code == EXIT_CONTRACT_OR_BUSINESS
    assert "Disallowed acquisition host" in out_evil.message

    # 4) HTTP 200 HTML page rejected cleanly without writing final output file!
    class _OpenerHtml:
        def open(self, req: urllib.request.Request, timeout: float = 30.0) -> object:
            body = b"<!DOCTYPE html><html><body>Maintenance</body></html>"
            return _FakeResp(body, headers={"Content-Length": str(len(body))})

    html_target = tmp_path / "outhtml.zip"
    out_html = acquire_bts_online(
        period="2025-01",
        output_path=html_target,
        settings=settings,
        opener_factory=lambda h, s, c: _OpenerHtml(),  # type: ignore[return-value]
        sleep_fn=sleeps.append,
    )
    assert not out_html.ok and out_html.exit_code == EXIT_CONTRACT_OR_BUSINESS
    assert not html_target.exists()

    # 5) Full 31-day synthetic Jan 2025 ZIP downloaded via mocked HTTP 200 -> ACQUIRED, then repeat -> VERIFIED_REUSE!
    rows_31 = [
        "FlightDate,REPORTING_AIRLINE,Flight_Number_Reporting_Airline,Origin,Dest,CRSDepTime,Cancelled,Diverted,ArrDelay,ArrDel15,Tail_Number,"
    ]
    for day in range(1, 32):
        d_str = dt.date(2025, 1, day).isoformat()
        rows_31.append(f"{d_str},ZZ,{day:04d},JFK,ORD,0900,0.00,0.00,0.00,0.00,N{day:03d}ZZ,")
    good_zip_buf = tmp_path / "src_31.zip"
    _write_csv_zip(good_zip_buf, "\n".join(rows_31) + "\n")
    good_bytes = good_zip_buf.read_bytes()

    class _OpenerGood:
        def open(self, req: urllib.request.Request, timeout: float = 30.0) -> object:
            return _FakeResp(
                good_bytes,
                headers={
                    "Content-Length": str(len(good_bytes)),
                    "Last-Modified": "Thu, 08 May 2025 14:59:27 GMT",
                    "ETag": '"test-etag-31"',
                },
            )

    ok_target = tmp_path / "inbox" / "bts-2025-01.zip"
    out_ok = acquire_bts_online(
        period="2025-01",
        output_path=ok_target,
        settings=settings,
        opener_factory=lambda h, s, c: _OpenerGood(),  # type: ignore[return-value]
        sleep_fn=sleeps.append,
    )
    assert out_ok.ok and out_ok.status == "ACQUIRED", out_ok.message
    assert ok_target.is_file() and companion_path_for(ok_target).is_file()

    # Repeat returns VERIFIED_REUSE without invoking opener!
    def _must_not_call(*args: object) -> object:
        raise AssertionError("Verified reuse must not perform any HTTP request.")

    out_reuse = acquire_bts_online(
        period="2025-01",
        output_path=ok_target,
        settings=settings,
        opener_factory=_must_not_call,  # type: ignore[arg-type]
        sleep_fn=sleeps.append,
    )
    assert out_reuse.ok and out_reuse.status == "VERIFIED_REUSE"
    assert out_reuse.file_sha256 == out_ok.file_sha256
