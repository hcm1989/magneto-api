"""v1.53 — GET /telemetry/mystique/energy/cost (paper d0aad0fb).

Pure: builds the cost body from an /energy/days body (energy_days.snapshot_days) at the locked
EDP tariff in app/bill_check.py (0.1638 EUR/kWh + 0.2833 EUR/day, no VAT/IEC/DGEG/CAV).
No I/O, no MQTT, no new topic, no state. Decimal ROUND_HALF_UP; float only on emit.

Rounding: kwh = wh/1000 to 0.001; energy_eur = r2(kwh x 0.1638); power_eur = r2(0.2833) per
day (every day, incl. today and missing days); total_eur = energy_eur + power_eur, null if wh null.
totals.power_eur = r2(days_requested x 0.2833) (eur_for rule). totals.total_eur is a LOWER BOUND
whenever days_missing > 0 or days_partial > 0.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any

from app.bill_check import (
    EDP_ENERGY_EUR_PER_KWH,
    EDP_POWER_EUR_PER_DAY,
    _emit_eur,
    _emit_kwh,
    _r2,
    _r3,
)

SCHEMA_VERSION = 1


def build_cost(days_body: dict[str, Any]) -> dict[str, Any]:
    power_day = _r2(EDP_POWER_EUR_PER_DAY)
    rows: list[dict[str, Any]] = []
    priced = missing = partial_n = 0
    sum_kwh = Decimal(0)
    sum_energy = Decimal(0)
    for d in days_body["days"]:
        wh = d.get("wh")
        partial = bool(d.get("partial"))
        if partial:
            partial_n += 1
        if wh is None:
            missing += 1
            rows.append(
                {
                    "day": d["day"],
                    "wh": None,
                    "kwh": None,
                    "partial": partial,
                    "today": bool(d.get("today")),
                    "energy_eur": None,
                    "power_eur": _emit_eur(power_day),
                    "total_eur": None,
                }
            )
            continue
        priced += 1
        kwh = _r3(Decimal(int(wh)) / Decimal(1000))
        energy = _r2(kwh * EDP_ENERGY_EUR_PER_KWH)
        sum_kwh += kwh
        sum_energy += energy
        rows.append(
            {
                "day": d["day"],
                "wh": int(wh),
                "kwh": _emit_kwh(kwh),
                "partial": partial,
                "today": bool(d.get("today")),
                "energy_eur": _emit_eur(energy),
                "power_eur": _emit_eur(power_day),
                "total_eur": _emit_eur(energy + power_day),
            }
        )
    n = int(days_body["days_requested"])
    power_total = _r2(Decimal(n) * EDP_POWER_EUR_PER_DAY)
    return {
        "schema_version": SCHEMA_VERSION,
        "tz": days_body["tz"],
        "as_of": days_body["as_of"],
        "days_requested": n,
        "prices": {
            "energy_eur_per_kwh": float(EDP_ENERGY_EUR_PER_KWH),
            "power_eur_per_day": float(EDP_POWER_EUR_PER_DAY),
            "source": "bill_check",
            "vat_included": False,
        },
        "days": rows,
        "totals": {
            "days_priced": priced,
            "days_missing": missing,
            "days_partial": partial_n,
            "kwh": _emit_kwh(sum_kwh),
            "energy_eur": _emit_eur(sum_energy),
            "power_eur": _emit_eur(power_total),
            "total_eur": _emit_eur(sum_energy + power_total),
        },
    }
