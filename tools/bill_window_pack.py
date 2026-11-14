"""v1.70 offline EDP bill-window pack (paper r3 b80ec943).

Read-only. Stdlib only. No env, no network, no service state file, no token.
Runs off the Pi on P1 line-format output.

Verdict window is T-1 only. T-0 is diagnostic. Evaluation order:
UNKNOWN, then FAIL, then PASS, then INCONCLUSIVE.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from zoneinfo import ZoneInfo

# 900 s is CARRY_OVER_S (app/energy_today.py:21). Not imported: this pack stays stdlib-only.
CARRY_OVER_S = 900
# Default of MAGNETO_ENERGY_MAX_KW (app/energy_today.py:28). The pack does not read env.
MAX_KW = Decimal("5")
ZONE = ZoneInfo("Europe/Lisbon")

ENERGY_EUR_PER_KWH = Decimal("0.1671")
DISCOUNT = Decimal("0.98")
POWER_EUR_PER_DAY = Decimal("0.2833")
ROUTE_ENERGY_EUR_PER_KWH = Decimal("0.1638")
ROUTE_TOLERANCE_KWH = 2

FLAT_BELOW_KWH = Decimal("1")
SPIKE_ABOVE_KWH = Decimal("120")
TOL_FRACTION = Decimal("0.02")
TOL_FLOOR_KWH = Decimal("5")
NEAREST_DAYS = 2

COST_RULE = "r2(kwh×0.1671×0.98)+r2(days×0.2833), round each line then sum"
UTF16_REASON = "re-save v170-p1.txt as UTF-8"
U1_REASON = (
    "EDP reading time may be 00:00 at the start of the dated day, not 24:00; "
    "confirm with E-REDES (U-1)"
)
T0_BLOCK_REASON = (
    "T-1 outside tol and T-0 not computable or T-0 boundary late (blocks FAIL only)."
)
Q2_WITHIN_REASON = "INCONCLUSIVE: within tolerance; supply point unconfirmed"

P1_LINE = re.compile(r"^\d{4}-\d{2}-\d{2} \d+ \S+ late=(true|false)$")

_UTF16_BOMS = (b"\xff\xfe", b"\xfe\xff")


class ParseError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Snap:
    date: date
    wh: int
    t_raw: str
    t: datetime
    late: bool
    line: int


def r2(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def emit_quant(d: Decimal, places: str) -> int | float:
    q = d.quantize(Decimal(places), rounding=ROUND_HALF_UP)
    whole = q.to_integral_value(rounding=ROUND_HALF_UP)
    if q == whole:
        return int(whole)
    return float(q)


def emit_kwh(d: Decimal) -> int | float:
    return emit_quant(d, "0.001")


def emit_eur(d: Decimal) -> int | float:
    return emit_quant(d, "0.01")


def local_midnight(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=ZONE)


def utc_z(dt: datetime) -> str:
    u = dt.astimezone(timezone.utc).replace(microsecond=0)
    return u.strftime("%Y-%m-%dT%H:%M:%SZ")


def window_hours(start: date, end_exclusive: date) -> int:
    """Elapsed hours from UTC epochs. Same-zone subtraction is not used."""
    a = local_midnight(start).timestamp()
    b = local_midnight(end_exclusive).timestamp()
    return int(round((b - a) / 3600.0))


def tolerance_kwh(billed: Decimal) -> Decimal:
    return max(billed * TOL_FRACTION, TOL_FLOOR_KWH)


def cost_eur(kwh: Decimal, days: int) -> Decimal:
    """Round each line, then sum. 347 kWh / 31 days → 65.60, not 65.61."""
    energy = r2(kwh * ENERGY_EUR_PER_KWH * DISCOUNT)
    power = r2(Decimal(days) * POWER_EUR_PER_DAY)
    return energy + power


def route_eur(kwh: Decimal, days: int) -> Decimal:
    """Existing bill-check eur_for: 0.1638 already rounded to 4 dp, then each line."""
    energy = r2(kwh * ROUTE_ENERGY_EUR_PER_KWH)
    power = r2(Decimal(days) * POWER_EUR_PER_DAY)
    return energy + power


def s4_outside(key: date, t: datetime) -> bool:
    """True when t (Lisbon) is outside [00:00 of key − 900 s, 00:00 of the next date)."""
    lo = local_midnight(key).timestamp() - CARRY_OVER_S
    hi = local_midnight(key + timedelta(days=1)).timestamp()
    ts = t.timestamp()
    return not (lo <= ts < hi)


def _parse_t(raw: str) -> datetime:
    text = raw
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZONE)
    return dt


def parse_p1(raw: bytes) -> list[Snap]:
    """P1 lines. UTF-16 BOM, a bad line, or a duplicate date raises ParseError."""
    if raw[:2] in _UTF16_BOMS:
        raise ParseError(UTF16_REASON)
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ParseError("P1 is not valid UTF-8") from exc
    seen: dict[date, int] = {}
    rows: list[Snap] = []
    for n, line in enumerate(text.split("\n"), 1):
        line = line.rstrip(" \r")
        if not line:
            continue
        if not P1_LINE.match(line):
            raise ParseError(f"line {n} does not match P1 format")
        date_s, wh_s, t_s, late_s = line.split()
        late_bit = late_s.split("=", 1)[1]
        try:
            d = date.fromisoformat(date_s)
        except ValueError as exc:
            raise ParseError(f"line {n} does not match P1 format") from exc
        try:
            t = _parse_t(t_s)
        except ValueError as exc:
            raise ParseError(f"line {n} does not match P1 format") from exc
        if d in seen:
            raise ParseError(f"duplicate date {d.isoformat()} at line {n}")
        seen[d] = n
        rows.append(
            Snap(
                date=d,
                wh=int(wh_s),
                t_raw=t_s,
                t=t,
                late=(late_bit == "true"),
                line=n,
            )
        )
    return rows


def _offset_s(t: datetime, boundary: date) -> int:
    return int(round(abs(t.timestamp() - local_midnight(boundary).timestamp())))


def _boundary_class(source: str, late: bool) -> str:
    if source == "nearest" and late:
        return "late+nearest"
    if source == "nearest":
        return "nearest"
    if late:
        return "late"
    return "snap"


def _select_exact(by_date: dict[date, Snap], boundary: date) -> Snap | None:
    return by_date.get(boundary)


def _select_t1(by_date: dict[date, Snap], boundary: date) -> tuple[Snap | None, str]:
    exact = by_date.get(boundary)
    if exact is not None:
        return exact, "snap"
    target = local_midnight(boundary).timestamp()
    best: tuple[float, date, Snap] | None = None
    for delta_d in range(-NEAREST_DAYS, NEAREST_DAYS + 1):
        if delta_d == 0:
            continue
        d = boundary + timedelta(days=delta_d)
        snap = by_date.get(d)
        if snap is None:
            continue
        dist = abs(snap.t.timestamp() - target)
        if best is None or dist < best[0] or (dist == best[0] and d < best[1]):
            best = (dist, d, snap)
    if best is None:
        return None, "missing"
    return best[2], "nearest"


def decide_verdict(
    *,
    unknown: bool,
    unknown_reasons: list[str] | None,
    delta_t1: Decimal | None,
    delta_t0: Decimal | None,
    tolerance: Decimal,
    q1: str | None,
    q2: str | None,
    t1_start: str,
    t1_end: str,
    t0_late: bool,
    has_flat: bool,
    has_spike: bool,
) -> tuple[str, list[str]]:
    """UNKNOWN → FAIL → PASS → INCONCLUSIVE. One verdict."""
    if q1 not in ("yes", "no", None):
        q1 = None
    if q2 not in ("yes", "no", None):
        q2 = None
    if unknown or delta_t1 is None:
        reasons = list(unknown_reasons or ["missing data or counter decrease"])
        return "UNKNOWN", reasons

    clean = (
        q1 == "yes"
        and q2 == "yes"
        and t1_start == "snap"
        and t1_end == "snap"
        and not has_flat
        and not has_spike
    )
    out1 = abs(delta_t1) > tolerance
    t0_ok = delta_t0 is not None and not t0_late
    out0 = delta_t0 is not None and abs(delta_t0) > tolerance
    same_side = delta_t0 is not None and (delta_t1 > 0) == (delta_t0 > 0)
    fail = clean and out1 and t0_ok and out0 and same_side
    pas = clean and not out1
    if fail:
        return "FAIL", ["T-1 and T-0 both outside tolerance on the same side"]
    if pas:
        return "PASS", ["T-1 within tolerance"]

    reasons: list[str] = []
    if out1 and delta_t0 is not None and abs(delta_t0) <= tolerance:
        reasons.append(U1_REASON)
    if q2 is None:
        if not out1:
            reasons.append(Q2_WITHIN_REASON)
        else:
            reasons.append("supply point unconfirmed (Q2)")
    if q1 is None:
        reasons.append("export unconfirmed (Q1)")
    if t1_start != "snap" or t1_end != "snap":
        reasons.append("boundary late or nearest")
    if has_flat:
        reasons.append("flat days")
    if has_spike:
        reasons.append("spike days")
    if q1 == "no":
        reasons.append("export present (--q1 no)")
    if q2 == "no":
        reasons.append("supply point not whole house (--q2 no)")
    # Adopted wording (Teca r3-delta N-1): only when T-1 is outside tol.
    if out1 and (delta_t0 is None or t0_late):
        reasons.append(T0_BLOCK_REASON)
    if out1 and out0 and not same_side:
        reasons.append("T-1 and T-0 outside tolerance on opposite sides")
    return "INCONCLUSIVE", reasons


def _kwh_delta(end_wh: int, start_wh: int) -> Decimal:
    return (Decimal(end_wh) - Decimal(start_wh)) / Decimal(1000)


def _flag_value(flag: str | None) -> bool | None:
    if flag is None:
        return None
    if flag == "yes":
        return True
    return False


def _boundary_json(snap: Snap | None, source: str, boundary: date) -> dict | None:
    if snap is None:
        return None
    return {
        "date": snap.date.isoformat(),
        "wh": snap.wh,
        "t": snap.t_raw,
        "late": snap.late,
        "offset_s": _offset_s(snap.t, boundary),
        "source": source,
    }


def _window(start: date, end_inclusive: date, *, role: str | None = None) -> dict:
    end_exclusive = end_inclusive + timedelta(days=1)
    body = {
        "start_utc": utc_z(local_midnight(start)),
        "end_utc": utc_z(local_midnight(end_exclusive)),
        "hours": window_hours(start, end_exclusive),
        "days": (end_inclusive - start).days + 1,
    }
    if role is not None:
        body["role"] = role
    return body


def build_report(
    snaps: list[Snap],
    *,
    start: date,
    end: date,
    billed_kwh: Decimal,
    billed_eur: Decimal,
    q1: str | None,
    q2: str | None,
    parse_error: str | None = None,
) -> dict:
    days = (end - start).days + 1
    t1_start_d = start
    t1_end_d = end + timedelta(days=1)
    t0_start_d = start - timedelta(days=1)
    t0_end_d = end
    # Day-flag / decrease / S-4 scope: the four boundary dates, inclusive.
    scope_lo = t0_start_d
    scope_hi = t1_end_d
    edge_lo = scope_lo - timedelta(days=1)
    edge_hi = scope_hi + timedelta(days=1)

    tol = tolerance_kwh(billed_kwh)
    window_t1 = _window(t1_start_d, end)
    window_t0 = _window(t0_start_d, end - timedelta(days=1), role="diagnostic")
    hours = window_t1["hours"]

    by_date = {s.date: s for s in snaps}
    unknown_reasons: list[str] = []
    if parse_error:
        unknown_reasons.append(parse_error)

    in_scope = sorted(
        (s for s in snaps if scope_lo <= s.date <= scope_hi),
        key=lambda s: s.date,
    )
    day_flags: list[dict] = []
    gaps: list[dict] = []
    for a, b in zip(in_scope, in_scope[1:]):
        gap_days = (b.date - a.date).days
        kwh = _kwh_delta(b.wh, a.wh)
        decreased = b.wh < a.wh
        if decreased:
            unknown_reasons.append(
                f"counter decrease between {a.date.isoformat()} and {b.date.isoformat()}"
            )
        if gap_days > 1:
            missing = [
                (a.date + timedelta(days=i)).isoformat()
                for i in range(1, gap_days)
            ]
            per_day = kwh / Decimal(gap_days)
            gaps.append(
                {
                    "from": a.date.isoformat(),
                    "to": b.date.isoformat(),
                    "days": gap_days,
                    "missing": missing,
                    "kwh": emit_kwh(kwh),
                    "per_day_kwh": emit_kwh(per_day),
                }
            )
        elif gap_days == 1 and not decreased:
            if kwh < FLAT_BELOW_KWH:
                day_flags.append(
                    {"day": a.date.isoformat(), "kwh": emit_kwh(kwh), "flag": "flat"}
                )
            elif kwh > SPIKE_ABOVE_KWH:
                day_flags.append(
                    {"day": a.date.isoformat(), "kwh": emit_kwh(kwh), "flag": "spike"}
                )

    for s in in_scope:
        if s4_outside(s.date, s.t):
            unknown_reasons.append(
                f"snapshot {s.date.isoformat()} t outside carry window (S-4)"
            )

    reported_only: list[dict] = []
    ordered = sorted(snaps, key=lambda s: s.date)
    for a, b in zip(ordered, ordered[1:]):
        in_a = scope_lo <= a.date <= scope_hi
        in_b = scope_lo <= b.date <= scope_hi
        if in_a and in_b:
            continue
        if a.date in (edge_lo, edge_hi) or b.date in (edge_lo, edge_hi):
            kwh = _kwh_delta(b.wh, a.wh)
            reported_only.append(
                {
                    "from": a.date.isoformat(),
                    "to": b.date.isoformat(),
                    "kwh": emit_kwh(kwh),
                    "decrease": b.wh < a.wh,
                }
            )
    for snap in ordered:
        if snap.date in (edge_lo, edge_hi) and s4_outside(snap.date, snap.t):
            reported_only.append({"date": snap.date.isoformat(), "s4": True})

    if parse_error:
        t1s = t1e = t0s = t0e = None
        src_s = src_e = "missing"
    else:
        t1s, src_s = _select_t1(by_date, t1_start_d)
        t1e, src_e = _select_t1(by_date, t1_end_d)
        t0s = _select_exact(by_date, t0_start_d)
        t0e = _select_exact(by_date, t0_end_d)
        if t1s is None:
            unknown_reasons.append(
                f"no T-1 snapshot within ±2 days of {t1_start_d.isoformat()}"
            )
        if t1e is None:
            unknown_reasons.append(
                f"no T-1 snapshot within ±2 days of {t1_end_d.isoformat()}"
            )
        # A nearest pick can sit on 9 Oct, 12 Nov, or another date outside the
        # day-flag scope. r3 still applies S-4 and the decrease rule to it.
        picked = [
            snap
            for snap in (t1s, t1e)
            if snap is not None and not (scope_lo <= snap.date <= scope_hi)
        ]
        picked_dates = {snap.date for snap in picked}
        for snap in picked:
            if s4_outside(snap.date, snap.t):
                reason = f"snapshot {snap.date.isoformat()} t outside carry window (S-4)"
                if reason not in unknown_reasons:
                    unknown_reasons.append(reason)
        for a, b in zip(ordered, ordered[1:]):
            if a.date not in picked_dates and b.date not in picked_dates:
                continue
            if b.wh < a.wh:
                reason = (
                    f"counter decrease between {a.date.isoformat()} and {b.date.isoformat()}"
                )
                if reason not in unknown_reasons:
                    unknown_reasons.append(reason)

    kwh_t1: Decimal | None = None
    kwh_t0: Decimal | None = None
    if t1s is not None and t1e is not None:
        kwh_t1 = _kwh_delta(t1e.wh, t1s.wh)
    # T-0 is exact-date only. A missing end nulls both the value and the band.
    if t0s is not None and t0e is not None:
        kwh_t0 = _kwh_delta(t0e.wh, t0s.wh)

    delta_t1 = None if kwh_t1 is None else kwh_t1 - billed_kwh
    delta_t0 = None if kwh_t0 is None else kwh_t0 - billed_kwh
    if kwh_t0 is None or kwh_t1 is None:
        band = None
    else:
        lo = min(kwh_t0, kwh_t1)
        hi = max(kwh_t0, kwh_t1)
        band = [emit_kwh(lo), emit_kwh(hi)]

    t0_late = bool(
        (t0s is not None and t0s.late) or (t0e is not None and t0e.late)
    )
    # A missing T-0 end is "not computable", which is not the same as late.
    if t0s is None or t0e is None:
        t0_late_for_verdict = False
    else:
        t0_late_for_verdict = t0_late

    has_flat = any(f["flag"] == "flat" for f in day_flags)
    has_spike = any(f["flag"] == "spike" for f in day_flags)
    cls_s = _boundary_class(src_s, t1s.late) if t1s is not None else "missing"
    cls_e = _boundary_class(src_e, t1e.late) if t1e is not None else "missing"

    bound = _bound_kwh(
        kwh_t1=kwh_t1,
        hours=hours,
        days=days,
        billed_kwh=billed_kwh,
        t1_start=t1s,
        t1_start_boundary=t1_start_d,
        t1_start_source=src_s,
        t1_end=t1e,
        t1_end_boundary=t1_end_d,
        t1_end_source=src_e,
    )

    verdict, reasons = decide_verdict(
        unknown=bool(unknown_reasons),
        unknown_reasons=unknown_reasons,
        delta_t1=delta_t1,
        delta_t0=delta_t0,
        tolerance=tol,
        q1=q1,
        q2=q2,
        t1_start=cls_s,
        t1_end=cls_e,
        t0_late=t0_late_for_verdict,
        has_flat=has_flat,
        has_spike=has_spike,
    )

    if kwh_t1 is None:
        cost = {
            "rule": COST_RULE,
            "our_eur": None,
            "billed_eur": emit_eur(billed_eur),
            "delta_eur": None,
        }
        route = {"eur_for": None, "tolerance_kwh": ROUTE_TOLERANCE_KWH}
    else:
        ours = cost_eur(kwh_t1, days)
        cost = {
            "rule": COST_RULE,
            "our_eur": emit_eur(ours),
            "billed_eur": emit_eur(billed_eur),
            "delta_eur": emit_eur(ours - billed_eur),
        }
        route = {
            "eur_for": emit_eur(route_eur(kwh_t1, days)),
            "tolerance_kwh": ROUTE_TOLERANCE_KWH,
        }

    return {
        "schema_version": 1,
        "window_T1": window_t1,
        "window_T0": window_t0,
        "boundary": {
            "T1_start": _boundary_json(t1s, src_s, t1_start_d),
            "T1_end": _boundary_json(t1e, src_e, t1_end_d),
            "T0_start": _boundary_json(t0s, "snap", t0_start_d) if t0s else None,
            "T0_end": _boundary_json(t0e, "snap", t0_end_d) if t0e else None,
        },
        "kwh_T1": None if kwh_t1 is None else emit_kwh(kwh_t1),
        "kwh_T0": None if kwh_t0 is None else emit_kwh(kwh_t0),
        "band_kwh": band,
        "bound_kwh": bound,
        "billed_kwh": emit_kwh(billed_kwh),
        "delta_kwh_T1": None if delta_t1 is None else emit_kwh(delta_t1),
        "delta_kwh_T0": None if delta_t0 is None else emit_kwh(delta_t0),
        "tolerance_kwh": emit_kwh(tol),
        "verdict": verdict,
        "reasons": reasons,
        "day_flags": day_flags,
        "gaps": gaps,
        "reported_only": reported_only,
        "confirmations": {
            "q1_export_none": _flag_value(q1),
            "q2_whole_house": _flag_value(q2),
        },
        "context": {
            "one_end_shift_1_day_kwh": emit_eur(billed_kwh / Decimal(days)),
        },
        "cost": cost,
        "route_compat": route,
        "split": {
            "status": "unavailable",
            "reason": "no sub-day history for window",
        },
        "edp_split_kwh": {"vazio": 165, "ponta": 23, "cheias": 159},
    }


def _bound_kwh(
    *,
    kwh_t1: Decimal | None,
    hours: int,
    days: int,
    billed_kwh: Decimal,
    t1_start: Snap | None,
    t1_start_boundary: date,
    t1_start_source: str,
    t1_end: Snap | None,
    t1_end_boundary: date,
    t1_end_source: str,
) -> dict | None:
    """typical = Σ offset_h × kwh_T1/hours; worst = Σ offset_h × 5 kW + 1 kWh per coarse end.

    Nearest also adds gap_days × (billed_kwh / days), as written next to the offset formula.
    offset is |t − that end's boundary midnight|, in hours.
    """
    if kwh_t1 is None or hours <= 0 or days <= 0:
        return None
    if t1_start is None or t1_end is None:
        return None
    ends = (
        (t1_start, t1_start_boundary, t1_start_source),
        (t1_end, t1_end_boundary, t1_end_source),
    )
    offset_h = Decimal(0)
    coarse = 0
    gap_days = 0
    for snap, boundary, source in ends:
        offset_h += Decimal(_offset_s(snap.t, boundary)) / Decimal(3600)
        if snap.wh % 1000 == 0:
            coarse += 1
        if source == "nearest":
            gap_days += abs((snap.date - boundary).days)
    rate = kwh_t1 / Decimal(hours)
    daily = billed_kwh / Decimal(days)
    gap = Decimal(gap_days) * daily
    typical = offset_h * rate + gap
    worst = offset_h * MAX_KW + Decimal(coarse) + gap
    return {"typical": emit_kwh(typical), "worst": emit_kwh(worst)}


def report_from_p1(
    raw: bytes,
    *,
    start: date,
    end: date,
    billed_kwh: Decimal,
    billed_eur: Decimal,
    q1: str | None,
    q2: str | None,
) -> dict:
    try:
        snaps = parse_p1(raw)
        err = None
    except ParseError as exc:
        snaps = []
        err = exc.reason
    return build_report(
        snaps,
        start=start,
        end=end,
        billed_kwh=billed_kwh,
        billed_eur=billed_eur,
        q1=q1,
        q2=q2,
        parse_error=err,
    )


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Offline EDP bill-window pack (v1.70). Reads a P1 text file only."
    )
    p.add_argument("--p1", required=True, help="P1 line file, e.g. v170-p1.txt")
    p.add_argument("--start", default="2026-10-11", help="first billed local date")
    p.add_argument("--end", default="2026-11-10", help="last billed local date")
    p.add_argument("--billed-kwh", default="347")
    p.add_argument("--billed-eur", default="65.60")
    p.add_argument("--q1", choices=("yes", "no"), default=None)
    p.add_argument("--q2", choices=("yes", "no"), default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        start = date.fromisoformat(args.start)
        end = date.fromisoformat(args.end)
        billed_kwh = Decimal(args.billed_kwh)
        billed_eur = Decimal(args.billed_eur)
    except (ValueError, InvalidOperation):
        sys.stderr.write("bad --start/--end or billed amount\n")
        return 2
    if end < start:
        sys.stderr.write("end before start\n")
        return 2
    path = Path(args.p1)
    try:
        raw = path.read_bytes()
    except OSError as exc:
        sys.stderr.write(f"cannot read {path}: {exc.strerror}\n")
        return 2
    report = report_from_p1(
        raw,
        start=start,
        end=end,
        billed_kwh=billed_kwh,
        billed_eur=billed_eur,
        q1=args.q1,
        q2=args.q2,
    )
    json.dump(report, sys.stdout, indent=2, ensure_ascii=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
