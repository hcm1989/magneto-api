"""v0.75 — EDP bill balance-check from bills.json + energy_snapshots.

Prices after 2% discount (Helder; EDP Simples 3.45 kVA; FT2026 K3426/340032072964):
energy 0.1638 €/kWh, power 0.2833 €/day. No VAT / IEC / DGEG / CAV.
"""
from __future__ import annotations

import json
import logging
import math
import os
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from app.energy_today import load_zone, local_day_bounds, wall_time
from app import energy_snapshots as es

log = logging.getLogger("magneto_api.bill_check")

# EDP Simples 3.45 kVA; 0.1671 €/kWh pre-discount → 0.1638 after 2%;
# 0.2891 €/day pre-discount → 0.2833 after 2%. Ref invoice FT2026 K3426/340032072964.
EDP_ENERGY_EUR_PER_KWH = Decimal("0.1638")
EDP_POWER_EUR_PER_DAY = Decimal("0.2833")

DEFAULT_BILLS_PATH = "/etc/magneto-api/bills.json"
OTHER_CHARGES_LABEL = "taxes/fees/other, not checked"
TOLERANCE_KWH = 2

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


def eur_for(kwh: Decimal | int | float, days: int) -> Decimal:
    """Per-term half-up to cents, then add."""
    e = _r2(Decimal(str(kwh)) * EDP_ENERGY_EUR_PER_KWH)
    p = _r2(Decimal(days) * EDP_POWER_EUR_PER_DAY)
    return e + p


def _dec_to_float(d: Decimal) -> float:
    return float(d)


def _parse_date(s: object) -> date | None:
    if not isinstance(s, str):
        return None
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def _finite_number(v: object) -> bool:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return False
    return math.isfinite(float(v))


def load_bills_file() -> tuple[str, list[dict[str, Any]] | None]:
    """Return ('ok', bills) | ('missing', None) | ('invalid', None)."""
    global _cache_path, _cache_mtime, _cache_bills, _invalid_logged_mtime
    path = bills_path()
    if not path.is_file():
        return "missing", None
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return "invalid", None
    sp = str(path)
    if (
        _cache_bills is not None
        and _cache_path == sp
        and _cache_mtime == mtime
    ):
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
    if end < start:
        row["reason"] = "end before start"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    billed_kwh = raw.get("billed_kwh")
    if not _finite_number(billed_kwh) or float(billed_kwh) < 0:
        row["reason"] = "bad billed_kwh"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    amount_due = raw.get("amount_due_eur")
    if not _finite_number(amount_due):
        row["reason"] = "bad amount_due_eur"
        row["start"] = start.isoformat()
        row["end"] = end.isoformat()
        return row

    days = (end - start).days + 1
    billed_kwh_f = float(billed_kwh)
    amount_due_f = float(amount_due)
    billed_eur = eur_for(billed_kwh_f, days)
    other = _r2(Decimal(str(amount_due_f)) - billed_eur)

    end_plus_1 = end + timedelta(days=1)
    snap_start = _snap_payload(start)
    snap_end = _snap_payload(end_plus_1)

    out: dict[str, Any] = {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "label": label,
        "days": days,
        "billed_kwh": billed_kwh_f,
        "amount_due_eur": amount_due_f,
        "billed_eur": _dec_to_float(billed_eur),
        "other_charges_eur": _dec_to_float(other),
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

    # pending: end+1 after today, or end+1 == today with no snapshot yet
    if today is None:
        out["status"] = "unknown"
        out["reason"] = "timezone unavailable"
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

    our_kwh = (wh1 - wh0) // 1000
    late = bool(snap_start["late"]) or bool(snap_end["late"])
    our_eur = eur_for(our_kwh, days)
    if float(billed_kwh_f).is_integer():
        delta_kwh: int | float = our_kwh - int(billed_kwh_f)
    else:
        delta_kwh = our_kwh - billed_kwh_f

    out["our_kwh"] = our_kwh
    out["our_eur"] = _dec_to_float(our_eur)
    out["delta_kwh"] = delta_kwh
    out["delta_eur"] = _dec_to_float(_r2(our_eur - billed_eur))

    if abs(float(delta_kwh)) <= TOLERANCE_KWH:
        verdict = "within tolerance"
    else:
        verdict = "check"
    out["verdict"] = verdict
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
