"""v0.75 — EDP bill balance-check from bills.json + energy_snapshots.

Prices after 2% discount (Helder; EDP Simples 3.45 kVA; FT2026 K3426/340032072964):
energy 0.1638 €/kWh, power 0.2833 €/day. No VAT / IEC / DGEG / CAV.

Input bounds (invalid row if outside):
  dates YYYY-MM-DD in [2020-01-01, 2100-12-31]; period days ≤ 400;
  0 ≤ billed_kwh ≤ 100000; |amount_due_eur| ≤ 1e6; both finite.
bills.json max size 256 KiB; a directory at the path is 'bills invalid'.
"""
from __future__ import annotations

import json
import logging
import math
import os
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from app.energy_today import load_zone, local_day_bounds, wall_time
from app import energy_snapshots as es

log = logging.getLogger("magneto_api.bill_check")

EDP_ENERGY_EUR_PER_KWH = Decimal("0.1638")
EDP_POWER_EUR_PER_DAY = Decimal("0.2833")

DEFAULT_BILLS_PATH = "/etc/magneto-api/bills.json"
OTHER_CHARGES_LABEL = "taxes/fees/other, not checked"
TOLERANCE_KWH = 2
BILLS_MAX_BYTES = 256 * 1024
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DATE_MIN = date(2020, 1, 1)
DATE_MAX = date(2100, 12, 31)
MAX_PERIOD_DAYS = 400
MAX_BILLED_KWH = Decimal("100000")
MAX_AMOUNT_DUE = Decimal("1000000")

_cache_path: str | None = None
_cache_mtime: float | None = None
_cache_bills: list[dict[str, Any]] | None = None
_invalid_logged_mtime: float | None = None


def bills_path() -> Path:
    raw = os.environ.get("MAGNETO_BILLS_PATH", "").strip()
    return Path(raw) if raw else Path(DEFAULT_BILLS_PATH)


def reset_for_tests() -> None:
    global _cache_path, _cache_mtime, _cache_bills, _invalid_logged_mtime
    _cache_path = None
    _cache_mtime = None
    _cache_bills = None
    _invalid_logged_mtime = None


def _r2(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _r3(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)


def eur_for(kwh: Decimal, days: int) -> Decimal:
    e = _r2(kwh * EDP_ENERGY_EUR_PER_KWH)
    p = _r2(Decimal(days) * EDP_POWER_EUR_PER_DAY)
    return e + p


def _emit_eur(d: Decimal) -> float:
    return float(_r2(d))


def _emit_kwh(d: Decimal) -> int | float:
    q = _r3(d)
    if q == q.to_integral_value():
        return int(q)
    return float(str(q))


def _parse_date(s: object) -> date | None:
    if not isinstance(s, str) or not DATE_RE.match(s):
        return None
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def _as_decimal(v: object) -> Decimal | None:
    if isinstance(v, bool) or v is None:
        return None
    try:
        if isinstance(v, int):
            d = Decimal(v)
        elif isinstance(v, float):
            if not math.isfinite(v):
                return None
            d = Decimal(str(v))
        elif isinstance(v, Decimal):
            d = v
        else:
            return None
    except (InvalidOperation, ValueError, OverflowError):
        return None
    if not d.is_finite():
        return None
    return d


def load_bills_file() -> tuple[str, list[dict[str, Any]] | None]:
    global _cache_path, _cache_mtime, _cache_bills, _invalid_logged_mtime
    path = bills_path()
    if path.exists() and not path.is_file():
        try:
            mtime = path.stat().st_mtime
        except OSError:
            mtime = None
        if mtime is not None and _invalid_logged_mtime != mtime:
            log.warning("bills invalid: path is not a file at %s", path)
            _invalid_logged_mtime = mtime
        return "invalid", None
    if not path.is_file():
        return "missing", None
    try:
        st = path.stat()
        mtime = st.st_mtime
        size = st.st_size
    except OSError:
        return "invalid", None
    sp = str(path)
    if size > BILLS_MAX_BYTES:
        if _invalid_logged_mtime != mtime:
            log.warning("bills invalid: file too large (%s bytes) at %s", size, sp)
            _invalid_logged_mtime = mtime
        _cache_path = sp
        _cache_mtime = mtime
        _cache_bills = None
        return "invalid", None
    if _cache_bills is not None and _cache_path == sp and _cache_mtime == mtime:
        return "ok", _cache_bills
    try:
        text = path.read_text(encoding="utf-8")
        data = json.loads(text)
    except Exception:  # noqa: BLE001
        if _invalid_logged_mtime != mtime:
            log.warning("bills invalid: unreadable or bad JSON at %s", sp)
            _invalid_logged_mtime = mtime
        _cache_path = sp
        _cache_mtime = mtime
        _cache_bills = None
        return "invalid", None
    if not isinstance(data, dict) or "bills" not in data:
        if _invalid_logged_mtime != mtime:
            log.warning("bills invalid: bad top level at %s", sp)
            _invalid_logged_mtime = mtime
        _cache_path = sp
        _cache_mtime = mtime
        _cache_bills = None
        return "invalid", None
    bills = data.get("bills")
    if not isinstance(bills, list):
        if _invalid_logged_mtime != mtime:
            log.warning("bills invalid: bills is not a list at %s", sp)
            _invalid_logged_mtime = mtime
        _cache_path = sp
        _cache_mtime = mtime
        _cache_bills = None
        return "invalid", None
    _cache_path = sp
    _cache_mtime = mtime
    _cache_bills = bills
    return "ok", bills


def _today_local() -> date | None:
    tz = load_zone()
    if tz is None:
        return None
    _start, _nxt, day_iso = local_day_bounds(tz, wall_time())
    return date.fromisoformat(day_iso)


def _snap_payload(day: date) -> dict[str, Any] | None:
    snap = es.get_snap(day.isoformat())
    if snap is None:
        return None
    d = snap.to_dict()
    d["date"] = day.isoformat()
    return d


def evaluate_bill(raw: object, today: date | None) -> dict[str, Any]:
    try:
        return _evaluate_bill_inner(raw, today)
    except Exception as exc:  # noqa: BLE001
        log.warning("bill row evaluation failed (%s)", type(exc).__name__)
        label = None
        if isinstance(raw, dict):
            lab = raw.get("label")
            if isinstance(lab, str):
                label = lab
        return {
            "status": "invalid",
            "reason": f"evaluation error: {type(exc).__name__}",
            "verdict": None,
            "label": label,
        }


def _evaluate_bill_inner(raw: object, today: date | None) -> dict[str, Any]:
    row: dict[str, Any] = {
        "status": "invalid",
        "reason": "bad row",
        "verdict": None,
        "label": None,
    }
    if not isinstance(raw, dict):
        row["reason"] = "row not an object"
        return row

    label = raw.get("label")
    if label is not None and not isinstance(label, str):
        row["reason"] = "bad label"
        return row
    row["label"] = label

    start = _parse_date(raw.get("start"))
    end = _parse_date(raw.get("end"))
    if start is None or end is None:
        row["reason"] = "bad date"
        row["start"] = raw.get("start")
        row["end"] = raw.get("end")
        return row
    if start < DATE_MIN or end > DATE_MAX or start > DATE_MAX or end < DATE_MIN:
        row["reason"] = "date out of bounds"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row
    if end < start:
        row["reason"] = "end before start"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    days = (end - start).days + 1
    if days > MAX_PERIOD_DAYS:
        row["reason"] = "period too long"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    billed_kwh = _as_decimal(raw.get("billed_kwh"))
    if billed_kwh is None or billed_kwh < 0 or billed_kwh > MAX_BILLED_KWH:
        row["reason"] = "bad billed_kwh"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    amount_due = _as_decimal(raw.get("amount_due_eur"))
    if amount_due is None or abs(amount_due) > MAX_AMOUNT_DUE:
        row["reason"] = "bad amount_due_eur"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    billed_eur = eur_for(billed_kwh, days)
    other = _r2(amount_due - billed_eur)

    try:
        end_plus_1 = end + timedelta(days=1)
    except OverflowError:
        row["reason"] = "date out of bounds"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    snap_start = _snap_payload(start)
    snap_end = _snap_payload(end_plus_1)

    out: dict[str, Any] = {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "label": label,
        "days": days,
        "billed_kwh": _emit_kwh(billed_kwh),
        "amount_due_eur": _emit_eur(amount_due),
        "billed_eur": _emit_eur(billed_eur),
        "other_charges_eur": _emit_eur(other),
        "other_charges_label": OTHER_CHARGES_LABEL,
        "snap_start": snap_start,
        "snap_end_plus_1": snap_end,
        "our_kwh": None,
        "our_eur": None,
        "delta_kwh": None,
        "delta_eur": None,
        "verdict": None,
        "reason": None,
    }

    if today is None:
        out["status"] = "unknown"
        out["reason"] = "timezone unavailable"
        return out

    # Missing start snap for a past start → unknown (not pending), even if end future
    if snap_start is None and start < today:
        out["status"] = "unknown"
        out["reason"] = "missing snapshot"
        return out

    if end_plus_1 > today:
        out["status"] = "pending"
        return out
    if end_plus_1 == today and snap_end is None:
        out["status"] = "pending"
        return out

    if snap_start is None or snap_end is None:
        out["status"] = "unknown"
        out["reason"] = "missing snapshot"
        return out

    wh0 = int(snap_start["wh"])
    wh1 = int(snap_end["wh"])
    if wh1 < wh0:
        out["status"] = "unknown"
        out["reason"] = "counter decreased"
        return out

    # v0.79: exact Wh delta → kWh to 0.1 (was whole-kWh floor)
    our_kwh = (Decimal(wh1 - wh0) / Decimal(1000)).quantize(
        Decimal("0.1"), rounding=ROUND_HALF_UP
    )
    late = bool(snap_start["late"]) or bool(snap_end["late"])
    our_eur = eur_for(our_kwh, days)
    delta_kwh = our_kwh - billed_kwh
    delta_eur = _r2(our_eur - billed_eur)

    out["our_kwh"] = _emit_kwh(our_kwh)
    out["our_eur"] = _emit_eur(our_eur)
    out["delta_kwh"] = _emit_kwh(delta_kwh)
    out["delta_eur"] = _emit_eur(delta_eur)

    if abs(delta_kwh) <= TOLERANCE_KWH:
        out["verdict"] = "within tolerance"
    else:
        out["verdict"] = "check"
    out["status"] = "partial" if late else "ok"
    return out


def build_response() -> dict[str, Any]:
    status, bills = load_bills_file()
    if status == "missing":
        raise FileNotFoundError("no bills yet")
    if status == "invalid" or bills is None:
        raise ValueError("bills invalid")
    today = _today_local()
    rows = [evaluate_bill(b, today) for b in bills]
    return {
        "prices": {
            "energy_eur_per_kwh": float(EDP_ENERGY_EUR_PER_KWH),
            "power_eur_per_day": float(EDP_POWER_EUR_PER_DAY),
        },
        "bills": rows,
    }
