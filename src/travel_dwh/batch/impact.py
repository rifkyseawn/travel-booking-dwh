"""Transitive impact expansion across OLD and NEW states for incremental loads and backfills."""

from __future__ import annotations

import datetime as dt
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.batch.dbt import ImpactRow
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC
from travel_dwh.ingest.admission import AdmissionResult


@dataclass
class ImpactPlan:
    """Resolved set of impacted entity keys and partition days tagged OLD/NEW."""

    run_id: str
    impacted_flights: set[str] = field(default_factory=set)
    impacted_bookings: set[str] = field(default_factory=set)
    impacted_payments: set[str] = field(default_factory=set)
    impacted_refunds: set[str] = field(default_factory=set)
    impacted_events: set[str] = field(default_factory=set)
    impacted_cohort_days: set[str] = field(default_factory=set)
    impacted_cashflow_days: set[str] = field(default_factory=set)
    impacted_payment_days: set[str] = field(default_factory=set)
    impacted_flight_days: set[str] = field(default_factory=set)
    rows: list[ImpactRow] = field(default_factory=list)
    control_records: list[dict[str, Any]] = field(default_factory=list)

    @property
    def total_changed_keys(self) -> int:
        return (
            len(self.impacted_flights)
            + len(self.impacted_bookings)
            + len(self.impacted_payments)
            + len(self.impacted_refunds)
            + len(self.impacted_events)
        )


def _read_parent_state(parent_db: Path | None) -> dict[str, list[tuple[Any, ...]]]:
    """Read existing OLD state relationships from a closed parent release DB (read-only)."""
    state: dict[str, list[tuple[Any, ...]]] = {
        "flights": [],
        "bookings": [],
        "payments": [],
        "refunds": [],
        "events": [],
    }
    if parent_db is None or not parent_db.is_file():
        return state

    conn = duckdb.connect(str(parent_db), read_only=True)
    try:
        conn.execute("SET TimeZone = 'UTC'")
        existing_tables = {
            (r[0], r[1])
            for r in conn.execute(
                "SELECT table_schema, table_name FROM information_schema.tables"
            ).fetchall()
        }
        if ("facts", "fact_flight_operations") in existing_tables:
            state["flights"] = conn.execute(
                "SELECT flight_id, CAST(flight_date_local AS VARCHAR) FROM facts.fact_flight_operations"
            ).fetchall()
        if ("facts", "fact_bookings") in existing_tables:
            state["bookings"] = conn.execute(
                "SELECT booking_id, customer_id, flight_id, promo_id, CAST(booking_date_utc AS VARCHAR) "
                "FROM facts.fact_bookings"
            ).fetchall()
        if ("facts", "fact_payments") in existing_tables:
            state["payments"] = conn.execute(
                "SELECT payment_id, booking_id, status, CAST(attempt_date_utc AS VARCHAR) "
                "FROM facts.fact_payments"
            ).fetchall()
        if ("facts", "fact_refunds") in existing_tables:
            state["refunds"] = conn.execute(
                "SELECT refund_id, payment_id, status, CAST(resolution_date_utc AS VARCHAR) "
                "FROM facts.fact_refunds"
            ).fetchall()
        if ("facts", "fact_booking_status_events") in existing_tables:
            state["events"] = conn.execute(
                "SELECT event_id, booking_id, CAST(event_date_utc AS VARCHAR) "
                "FROM facts.fact_booking_status_events"
            ).fetchall()
    finally:
        conn.close()
    return state


def _expand_impact_graph(
    *,
    run_id: str,
    old_state: Mapping[str, Sequence[tuple[Any, ...]]],
    admission: AdmissionResult,
    seed_flights: set[str],
    seed_customers: set[str],
    seed_promos: set[str],
    seed_bookings: set[str],
    seed_payments: set[str],
    seed_refunds: set[str],
    seed_events: set[str],
    seed_reasons: Mapping[tuple[str, str], list[str]],
) -> ImpactPlan:
    """Expand seed keys transitively across BOTH OLD parent state and NEW admitted winners."""
    # Build lookup indexes across BOTH OLD and NEW states.
    old_bookings_by_customer: dict[str, set[str]] = defaultdict(set)
    old_bookings_by_flight: dict[str, set[str]] = defaultdict(set)
    old_bookings_by_promo: dict[str, set[str]] = defaultdict(set)
    old_booking_dates: dict[str, set[str]] = defaultdict(set)
    old_payments_by_booking: dict[str, set[str]] = defaultdict(set)
    old_payment_to_booking: dict[str, str] = {}
    old_payment_dates: dict[str, set[str]] = defaultdict(set)
    old_refunds_by_payment: dict[str, set[str]] = defaultdict(set)
    old_refund_to_payment: dict[str, str] = {}
    old_refund_res_dates: dict[str, set[str]] = defaultdict(set)
    old_events_by_booking: dict[str, set[str]] = defaultdict(set)
    old_event_to_booking: dict[str, str] = {}
    old_flight_dates: dict[str, set[str]] = defaultdict(set)

    for fid, fday in old_state["flights"]:
        old_flight_dates[str(fid)].add(str(fday))
    for bid, cid, fid, pid, bday in old_state["bookings"]:
        s_bid = str(bid)
        old_bookings_by_customer[str(cid)].add(s_bid)
        old_bookings_by_flight[str(fid)].add(s_bid)
        if pid is not None:
            old_bookings_by_promo[str(pid)].add(s_bid)
        old_booking_dates[s_bid].add(str(bday))
    for pay_id, bid, _, aday in old_state["payments"]:
        s_pay, s_bid = str(pay_id), str(bid)
        old_payments_by_booking[s_bid].add(s_pay)
        old_payment_to_booking[s_pay] = s_bid
        old_payment_dates[s_pay].add(str(aday))
    for ref_id, pay_id, _, rday in old_state["refunds"]:
        s_ref, s_pay = str(ref_id), str(pay_id)
        old_refunds_by_payment[s_pay].add(s_ref)
        old_refund_to_payment[s_ref] = s_pay
        old_refund_res_dates[s_ref].add(str(rday))
    for ev_id, bid, _ in old_state["events"]:
        s_ev, s_bid = str(ev_id), str(bid)
        old_events_by_booking[s_bid].add(s_ev)
        old_event_to_booking[s_ev] = s_bid

    # NEW state indexes from admitted winners.
    new_bookings_by_customer: dict[str, set[str]] = defaultdict(set)
    new_bookings_by_flight: dict[str, set[str]] = defaultdict(set)
    new_bookings_by_promo: dict[str, set[str]] = defaultdict(set)
    new_booking_dates: dict[str, set[str]] = defaultdict(set)
    new_payments_by_booking: dict[str, set[str]] = defaultdict(set)
    new_payment_to_booking: dict[str, str] = {}
    new_payment_dates: dict[str, set[str]] = defaultdict(set)
    new_refunds_by_payment: dict[str, set[str]] = defaultdict(set)
    new_refund_to_payment: dict[str, str] = {}
    new_refund_res_dates: dict[str, set[str]] = defaultdict(set)
    new_events_by_booking: dict[str, set[str]] = defaultdict(set)
    new_event_to_booking: dict[str, str] = {}
    new_flight_dates: dict[str, set[str]] = defaultdict(set)

    for w in admission.winners_by_feed["flights"].values():
        v = w.values
        new_flight_dates[str(v["flight_id"])].add(v["flight_date_local"].isoformat())
    for w in admission.winners_by_feed["bookings"].values():
        v = w.values
        bid = str(v["booking_id"])
        new_bookings_by_customer[str(v["customer_id"])].add(bid)
        new_bookings_by_flight[str(v["flight_id"])].add(bid)
        if v["promo_id"] is not None:
            new_bookings_by_promo[str(v["promo_id"])].add(bid)
        new_booking_dates[bid].add(v["booked_at_utc"].astimezone(UTC).date().isoformat())
    for w in admission.winners_by_feed["payments"].values():
        v = w.values
        pay_id, bid = str(v["payment_id"]), str(v["booking_id"])
        new_payments_by_booking[bid].add(pay_id)
        new_payment_to_booking[pay_id] = bid
        new_payment_dates[pay_id].add(v["attempted_at_utc"].astimezone(UTC).date().isoformat())
    for w in admission.winners_by_feed["refunds"].values():
        v = w.values
        ref_id, pay_id = str(v["refund_id"]), str(v["payment_id"])
        new_refunds_by_payment[pay_id].add(ref_id)
        new_refund_to_payment[ref_id] = pay_id
        new_refund_res_dates[ref_id].add(v["resolved_at_utc"].astimezone(UTC).date().isoformat())
    for w in admission.winners_by_feed["booking_events"].values():
        v = w.values
        ev_id, bid = str(v["event_id"]), str(v["booking_id"])
        new_events_by_booking[bid].add(ev_id)
        new_event_to_booking[ev_id] = bid

    reasons: dict[tuple[str, str], set[str]] = defaultdict(set)
    for k, rlist in seed_reasons.items():
        reasons[k].update(rlist)

    impacted_flights = set(seed_flights)
    impacted_bookings = set(seed_bookings)
    impacted_payments = set(seed_payments)
    impacted_refunds = set(seed_refunds)
    impacted_events = set(seed_events)

    # 1) Expand customer, promo, and flight seeds -> bookings (both OLD and NEW).
    for cid in seed_customers:
        for bid in old_bookings_by_customer[cid] | new_bookings_by_customer[cid]:
            impacted_bookings.add(bid)
            reasons[("bookings", bid)].add(f"customer_version:{cid}")
    for pid in seed_promos:
        for bid in old_bookings_by_promo[pid] | new_bookings_by_promo[pid]:
            impacted_bookings.add(bid)
            reasons[("bookings", bid)].add(f"promo:{pid}")
    for fid in seed_flights:
        for bid in old_bookings_by_flight[fid] | new_bookings_by_flight[fid]:
            impacted_bookings.add(bid)
            reasons[("bookings", bid)].add(f"flight:{fid}")

    # 2) Expand refund seeds -> parent payment -> booking (both OLD and NEW).
    for ref_id in list(impacted_refunds):
        for p_map in (old_refund_to_payment, new_refund_to_payment):
            pay_id = p_map.get(ref_id)
            if pay_id:
                impacted_payments.add(pay_id)
                reasons[("payments", pay_id)].add(f"refund:{ref_id}")

    # 3) Expand payment seeds -> parent booking (both OLD and NEW).
    for pay_id in list(impacted_payments):
        for b_map in (old_payment_to_booking, new_payment_to_booking):
            bid = b_map.get(pay_id)
            if bid:
                impacted_bookings.add(bid)
                reasons[("bookings", bid)].add(f"payment:{pay_id}")

    # 4) Expand event seeds -> parent booking (both OLD and NEW).
    for ev_id in list(impacted_events):
        for b_map in (old_event_to_booking, new_event_to_booking):
            bid = b_map.get(ev_id)
            if bid:
                impacted_bookings.add(bid)
                reasons[("bookings", bid)].add(f"event:{ev_id}")

    # 5) Expand EVERY affected booking to ALL of its payments, refunds, and events (complete key history).
    # Note: Do NOT propagate from a merely referenced unchanged flight to other passengers!
    for bid in sorted(impacted_bookings):
        for pay_id in old_payments_by_booking[bid] | new_payments_by_booking[bid]:
            impacted_payments.add(pay_id)
            reasons[("payments", pay_id)].add(f"booking:{bid}")
        for ev_id in old_events_by_booking[bid] | new_events_by_booking[bid]:
            impacted_events.add(ev_id)
            reasons[("booking_events", ev_id)].add(f"booking:{bid}")

    for pay_id in sorted(impacted_payments):
        for ref_id in old_refunds_by_payment[pay_id] | new_refunds_by_payment[pay_id]:
            impacted_refunds.add(ref_id)
            reasons[("refunds", ref_id)].add(f"payment:{pay_id}")

    # 6) Collect impacted OLD and NEW partition dates for P1 daily mart partition replacement.
    impacted_flight_days: set[str] = set()
    for fid in impacted_flights:
        impacted_flight_days |= old_flight_dates[fid] | new_flight_dates[fid]

    impacted_cohort_days: set[str] = set()
    for bid in impacted_bookings:
        impacted_cohort_days |= old_booking_dates[bid] | new_booking_dates[bid]

    impacted_payment_days: set[str] = set()
    impacted_cashflow_days: set[str] = set()
    for pay_id in impacted_payments:
        pdays = old_payment_dates[pay_id] | new_payment_dates[pay_id]
        impacted_payment_days |= pdays
        impacted_cashflow_days |= pdays
    for ref_id in impacted_refunds:
        impacted_cashflow_days |= old_refund_res_dates[ref_id] | new_refund_res_dates[ref_id]

    plan = ImpactPlan(
        run_id=run_id,
        impacted_flights=impacted_flights,
        impacted_bookings=impacted_bookings,
        impacted_payments=impacted_payments,
        impacted_refunds=impacted_refunds,
        impacted_events=impacted_events,
        impacted_cohort_days=impacted_cohort_days,
        impacted_cashflow_days=impacted_cashflow_days,
        impacted_payment_days=impacted_payment_days,
        impacted_flight_days=impacted_flight_days,
    )

    # Emit side-tagged rows for raw.raw_impact and validated control_records.
    old_key_sets: dict[str, set[str]] = {
        "flights": set(old_flight_dates.keys()),
        "bookings": set(old_booking_dates.keys()),
        "payments": set(old_payment_to_booking.keys()),
        "refunds": set(old_refund_to_payment.keys()),
        "booking_events": set(old_event_to_booking.keys()),
        "cohort_days": {d for days in old_booking_dates.values() for d in days},
        "payment_days": {d for days in old_payment_dates.values() for d in days},
        "cashflow_days": {d for days in old_payment_dates.values() for d in days}
        | {d for days in old_refund_res_dates.values() for d in days},
        "flight_days": {d for days in old_flight_dates.values() for d in days},
    }
    new_key_sets: dict[str, set[str]] = {
        "flights": set(new_flight_dates.keys()),
        "bookings": set(new_booking_dates.keys()),
        "payments": set(new_payment_to_booking.keys()),
        "refunds": set(new_refund_to_payment.keys()),
        "booking_events": set(new_event_to_booking.keys()),
        "cohort_days": {d for days in new_booking_dates.values() for d in days},
        "payment_days": {d for days in new_payment_dates.values() for d in days},
        "cashflow_days": {d for days in new_payment_dates.values() for d in days}
        | {d for days in new_refund_res_dates.values() for d in days},
        "flight_days": {d for days in new_flight_dates.values() for d in days},
    }

    entity_to_keys: list[tuple[str, set[str]]] = [
        ("flights", impacted_flights),
        ("bookings", impacted_bookings),
        ("payments", impacted_payments),
        ("refunds", impacted_refunds),
        ("booking_events", impacted_events),
        ("cohort_days", impacted_cohort_days),
        ("payment_days", impacted_payment_days),
        ("cashflow_days", impacted_cashflow_days),
        ("flight_days", impacted_flight_days),
    ]

    from travel_dwh.contracts import load_control_contracts

    ctrl_contracts = load_control_contracts()
    for entity, keys in entity_to_keys:
        for key in sorted(keys):
            reason_list = sorted(reasons.get((entity, key), {f"expanded:{entity}"}))
            reasons_json = json.dumps(reason_list, ensure_ascii=False)
            sides: list[str] = []
            if key in old_key_sets[entity]:
                sides.append("OLD")
            if key in new_key_sets[entity]:
                sides.append("NEW")
            if not sides:
                sides.append("NEW")
            for side in sides:
                plan.rows.append(
                    ImpactRow(entity=entity, entity_key=key, side=side, reasons_json=reasons_json)
                )
                ctrl = {
                    "schema_version": SCHEMA_VERSION_V1,
                    "run_id": run_id,
                    "entity": entity,
                    "key": json.dumps([key], ensure_ascii=False),
                    "side": side,
                    "reasons": reason_list,
                }
                assert validate_control_record("impact", ctrl, contracts=ctrl_contracts) == []
                plan.control_records.append(ctrl)

    return plan


def compute_delta_impact_plan(
    *,
    run_id: str,
    parent_db: Path | None,
    admission: AdmissionResult,
    delta_batch_ids: Sequence[str],
    extra_seed_flights: Sequence[str] = (),
) -> ImpactPlan:
    """Compute transitive impact plan seeded by new ACCEPTED winners in delta_batch_ids."""
    delta_set = set(delta_batch_ids)
    old_state = _read_parent_state(parent_db)

    seed_flights: set[str] = set(extra_seed_flights)
    seed_customers: set[str] = set()
    seed_promos: set[str] = set()
    seed_bookings: set[str] = set()
    seed_payments: set[str] = set()
    seed_refunds: set[str] = set()
    seed_events: set[str] = set()
    seed_reasons: dict[tuple[str, str], list[str]] = defaultdict(list)

    for fid in extra_seed_flights:
        seed_reasons[("flights", fid)].append("restatement_seed")

    # Auto-detect restated (moved date) or removed flights compared to closed parent state
    new_flights_by_id = {
        str(w.values["flight_id"]): w.values["flight_date_local"].isoformat()
        for w in admission.winners_by_feed["flights"].values()
    }
    for old_fid, old_fday in old_state["flights"]:
        s_fid = str(old_fid)
        new_fday = new_flights_by_id.get(s_fid)
        if new_fday is None or new_fday != str(old_fday):
            seed_flights.add(s_fid)
            seed_reasons[("flights", s_fid)].append("restated_or_removed_flight")

    for w in admission.winners_by_feed["flights"].values():
        if w.locator.batch_id in delta_set:
            fid = str(w.values["flight_id"])
            seed_flights.add(fid)
            seed_reasons[("flights", fid)].append(f"new_winner:{w.locator.batch_id}")
    for w in admission.winners_by_feed["customer_versions"].values():
        if w.locator.batch_id in delta_set:
            seed_customers.add(str(w.values["customer_id"]))
    for w in admission.winners_by_feed["promotions"].values():
        if w.locator.batch_id in delta_set:
            seed_promos.add(str(w.values["promo_id"]))
    for w in admission.winners_by_feed["bookings"].values():
        if w.locator.batch_id in delta_set:
            bid = str(w.values["booking_id"])
            seed_bookings.add(bid)
            seed_reasons[("bookings", bid)].append(f"new_winner:{w.locator.batch_id}")
    for w in admission.winners_by_feed["payments"].values():
        if w.locator.batch_id in delta_set:
            pay_id = str(w.values["payment_id"])
            seed_payments.add(pay_id)
            seed_reasons[("payments", pay_id)].append(f"new_winner:{w.locator.batch_id}")
    for w in admission.winners_by_feed["refunds"].values():
        if w.locator.batch_id in delta_set:
            ref_id = str(w.values["refund_id"])
            seed_refunds.add(ref_id)
            seed_reasons[("refunds", ref_id)].append(f"new_winner:{w.locator.batch_id}")
    for w in admission.winners_by_feed["booking_events"].values():
        if w.locator.batch_id in delta_set:
            ev_id = str(w.values["event_id"])
            seed_events.add(ev_id)
            seed_reasons[("booking_events", ev_id)].append(f"new_winner:{w.locator.batch_id}")

    return _expand_impact_graph(
        run_id=run_id,
        old_state=old_state,
        admission=admission,
        seed_flights=seed_flights,
        seed_customers=seed_customers,
        seed_promos=seed_promos,
        seed_bookings=seed_bookings,
        seed_payments=seed_payments,
        seed_refunds=seed_refunds,
        seed_events=seed_events,
        seed_reasons=seed_reasons,
    )


def compute_backfill_impact_plan(
    *,
    run_id: str,
    parent_db: Path | None,
    admission: AdmissionResult,
    from_date: dt.date,
    to_date: dt.date,
) -> ImpactPlan:
    """Seed all matching UTC [from_date, to_date+1d) and inclusive local flight dates, then expand transitively."""
    if from_date > to_date:
        raise ValueError(f"Backfill start date ({from_date}) cannot be after end date ({to_date}).")

    win_start = dt.datetime(from_date.year, from_date.month, from_date.day, 0, 0, 0, tzinfo=UTC)
    day_after = to_date + dt.timedelta(days=1)
    win_end = dt.datetime(day_after.year, day_after.month, day_after.day, 0, 0, 0, tzinfo=UTC)

    old_state = _read_parent_state(parent_db)
    seed_flights: set[str] = set()
    seed_customers: set[str] = set()
    seed_promos: set[str] = set()
    seed_bookings: set[str] = set()
    seed_payments: set[str] = set()
    seed_refunds: set[str] = set()
    seed_events: set[str] = set()
    seed_reasons: dict[tuple[str, str], list[str]] = defaultdict(list)

    label = f"backfill:{from_date.isoformat()}..{to_date.isoformat()}"

    for w in admission.winners_by_feed["flights"].values():
        fdate = w.values["flight_date_local"]
        if from_date <= fdate <= to_date:
            fid = str(w.values["flight_id"])
            seed_flights.add(fid)
            seed_reasons[("flights", fid)].append(label)

    for w in admission.winners_by_feed["customer_versions"].values():
        ts = w.values["effective_from_utc"].astimezone(UTC)
        if win_start <= ts < win_end:
            seed_customers.add(str(w.values["customer_id"]))

    for w in admission.winners_by_feed["promotions"].values():
        v_from = w.values["valid_from_utc"].astimezone(UTC)
        v_to = w.values["valid_to_utc"].astimezone(UTC)
        if v_from < win_end and v_to > win_start:
            seed_promos.add(str(w.values["promo_id"]))

    for w in admission.winners_by_feed["bookings"].values():
        ts = w.values["booked_at_utc"].astimezone(UTC)
        if win_start <= ts < win_end:
            bid = str(w.values["booking_id"])
            seed_bookings.add(bid)
            seed_reasons[("bookings", bid)].append(label)

    for w in admission.winners_by_feed["payments"].values():
        ts = w.values["attempted_at_utc"].astimezone(UTC)
        if win_start <= ts < win_end:
            pay_id = str(w.values["payment_id"])
            seed_payments.add(pay_id)
            seed_reasons[("payments", pay_id)].append(label)

    for w in admission.winners_by_feed["refunds"].values():
        req_ts = w.values["requested_at_utc"].astimezone(UTC)
        res_ts = w.values["resolved_at_utc"].astimezone(UTC)
        if (win_start <= req_ts < win_end) or (win_start <= res_ts < win_end):
            ref_id = str(w.values["refund_id"])
            seed_refunds.add(ref_id)
            seed_reasons[("refunds", ref_id)].append(label)

    for w in admission.winners_by_feed["booking_events"].values():
        ts = w.values["occurred_at_utc"].astimezone(UTC)
        if win_start <= ts < win_end:
            ev_id = str(w.values["event_id"])
            seed_events.add(ev_id)
            seed_reasons[("booking_events", ev_id)].append(label)

    return _expand_impact_graph(
        run_id=run_id,
        old_state=old_state,
        admission=admission,
        seed_flights=seed_flights,
        seed_customers=seed_customers,
        seed_promos=seed_promos,
        seed_bookings=seed_bookings,
        seed_payments=seed_payments,
        seed_refunds=seed_refunds,
        seed_events=seed_events,
        seed_reasons=seed_reasons,
    )
