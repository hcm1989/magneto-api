"""v1.128 - EUR per Europe/Lisbon local hour: the /energy/hours body priced at the locked EDP tariff.

Pure builder. No I/O, no MQTT, no persistence, no clock, no nested locks: the caller builds the
hours body (app.energy_hours.snapshot_hours) and passes it in. ``hours_body`` and every nested
dict/list are left unchanged (the builder works on a deepcopy).

ONE rounding rule, the bill-check rule (app.bill_check._r2 / _emit_eur): per hour,
  energy_eur = round_half_up((wh / 1000) x 0.1638, 0.01)   from the raw Wh, not the displayed kwh
Unknown hours (wh == 0 and partial is True) have energy_eur null, never 0.00.
A measured-zero hour (wh == 0 and partial is False) is 0.0.
Day energy_eur is the sum of the already-rounded priced hourly values; null when none priced.
The standing charge (0.2833 EUR/day) is echoed in prices and never allocated to an hour or a day.
Tariff: no VAT.
"""

from __future__ import annotations

import copy
from decimal import Decimal

from app.bill_check import (
    EDP_ENERGY_EUR_PER_KWH,
    EDP_POWER_EUR_PER_DAY,
    _emit_eur,
    _r2,
)

SCHEMA_VERSION = 1
ROUNDING = (
    "per hour, half-up to 0.01: energy_eur = wh / 1000 x price from the raw Wh; "
    "day energy_eur = sum of priced hourly energy_eur; standing charge is per day, not per hour"
)


def _hour_energy_decimal(wh: int) -> Decimal:
    """Raw Wh -> already-rounded hourly energy EUR (Decimal, 0.01 half-up)."""
    return _r2(Decimal(int(wh)) / Decimal(1000) * EDP_ENERGY_EUR_PER_KWH)


def price_wh(wh: int) -> float:
    """Raw Wh -> hourly energy_eur as emitted JSON float."""
    return _emit_eur(_hour_energy_decimal(wh))


def _hour_energy(wh: int, partial: bool) -> Decimal | None:
    if int(wh) == 0 and partial is True:
        return None
    return _hour_energy_decimal(int(wh))


def _price_day(day: dict) -> dict:
    buckets = []
    priced: list[Decimal] = []
    hours_partial = 0
    for src in day["buckets"]:
        energy = _hour_energy(src["wh"], src["partial"])
        buckets.append(
            {
                "start": src["start"],
                "kwh": src["kwh"],
                "wh": src["wh"],
                "partial": src["partial"],
                "in_progress": src["in_progress"],
                "energy_eur": None if energy is None else _emit_eur(energy),
            }
        )
        if src["partial"] is True:
            hours_partial += 1
        if energy is not None:
            priced.append(energy)
    hours_priced = len(priced)
    hours_unpriced = len(buckets) - hours_priced
    day_eur = None if hours_priced == 0 else _emit_eur(sum(priced, Decimal(0)))
    return {
        "day": day["day"],
        "day_start": day["day_start"],
        "total": day["total"],
        "partial": day["partial"],
        "since": day["since"],
        "hours_priced": hours_priced,
        "hours_unpriced": hours_unpriced,
        "hours_partial": hours_partial,
        "energy_eur": day_eur,
        "lower_bound": hours_unpriced > 0 or hours_partial > 0,
        "buckets": buckets,
    }


def build_energy_hours_cost(hours_body: dict) -> dict:
    """-> the /energy/hours body with EUR added per hour and per day. Input left unchanged."""
    body = copy.deepcopy(hours_body)
    yesterday = body["yesterday"]
    return {
        "schema_version": SCHEMA_VERSION,
        "tz": body["tz"],
        "as_of": body["as_of"],
        "prices": {
            "energy_eur_per_kwh": float(EDP_ENERGY_EUR_PER_KWH),
            "power_eur_per_day": float(EDP_POWER_EUR_PER_DAY),
            "source": "bill_check",
            "vat_included": False,
            "rounding": ROUNDING,
        },
        "today": _price_day(body["today"]),
        "yesterday": None if yesterday is None else _price_day(yesterday),
    }


async def get_energy_hours_cost_snapshot(value):
    """One lock-consistent snapshot_hours, then pure pricing after release. Read-only."""
    from app import energy_hours as eh
    from app import mqtt_cache as mc

    async with mc._lock:  # exactly one; snapshot_hours is sync; no Await nodes inside
        body = eh.snapshot_hours(value)
    if body is None:
        return None
    return build_energy_hours_cost(body)
