"""v1.107 - EUR per local calendar day: the /energy/daily rows priced at the locked EDP tariff.

Pure builder. No I/O, no MQTT, no persistence, no clock, no locks, no backfill, no live-meter
calls: the caller builds the daily body (app.energy_daily.build_daily) and passes it in.
``daily_body`` and every nested dict/list are left unchanged.

ONE rounding rule, the bill-check rule (app.bill_check.eur_for): per row,
  energy_eur = round_half_up(kwh x 0.1638, 0.01)   (kwh = the row's own 0.1 kWh value)
  power_eur  = round_half_up(1 x 0.2833, 0.01)     (Decimal("0.28"))
  total_eur  = energy_eur + power_eur
so a priced row equals eur_for(kwh, 1) and equals /energy/window/cost for start = end = that day.
Totals are sums of the already rounded priced rows; nothing is re-priced or re-rounded.

A row with kWh (ok / partial, including a measured 0 Wh) is priced for one calendar day.
A row without kWh (pending / unknown, ``wh is None``) has all three EUR fields null, never 0.00
and never 0.28. Per-row ``priced`` is omitted (Q4). Tariff: no VAT.

totals key order matches months/cost and weeks/cost (energy_weeks_cost.py:77-89): status counts
(ok, partial, pending, unknown), then days_priced, days_unpriced, kwh, energy_eur, power_eur,
total_eur. That is not the /energy/daily totals order (ok, partial, unknown, pending).

Teca N-3: ``totals.kwh`` is emitted with ``_emit_kwh`` and is ``int | float | null`` (an exact
integer when the sum is whole, a float otherwise). Per-day ``row["kwh"]`` from ``build_daily``
is ``float | null``. When ``days_priced == 0`` the four sum fields are null, never 0.0.
"""

from decimal import Decimal

from app.bill_check import (
    EDP_ENERGY_EUR_PER_KWH,
    EDP_POWER_EUR_PER_DAY,
    _emit_eur,
    _emit_kwh,
    _r2,
)

SCHEMA_VERSION = 1
ROUNDING = "per day, half-up to 0.01: energy = kwh x price, power = 1 x price, total = energy + power"


def _price_row(row):
    out = {
        "day": row["day"],
        "status": row["status"],
        "reason": row["reason"],
        "late": row["late"],
        "wh": row["wh"],
        "kwh": row["kwh"],
        "energy_eur": None,
        "power_eur": None,
        "total_eur": None,
    }
    if row["wh"] is None:
        return out, None
    kwh = Decimal(str(row["kwh"]))
    energy = _r2(kwh * EDP_ENERGY_EUR_PER_KWH)
    power = _r2(Decimal(1) * EDP_POWER_EUR_PER_DAY)
    out["energy_eur"] = _emit_eur(energy)
    out["power_eur"] = _emit_eur(power)
    out["total_eur"] = _emit_eur(energy + power)
    return out, (kwh, energy, power)


def build_daily_cost(daily_body):
    """-> the /energy/daily body with EUR added per day and in the totals."""
    rows = []
    priced = 0
    sum_kwh = sum_energy = sum_power = Decimal(0)
    for src in daily_body["days"]:
        row, parts = _price_row(src)
        rows.append(row)
        if parts is not None:
            priced += 1
            sum_kwh += parts[0]
            sum_energy += parts[1]
            sum_power += parts[2]
    src_totals = daily_body["totals"]
    some = priced > 0
    totals = {
        "days_ok": src_totals["days_ok"],
        "days_partial": src_totals["days_partial"],
        "days_pending": src_totals["days_pending"],
        "days_unknown": src_totals["days_unknown"],
        "days_priced": priced,
        "days_unpriced": len(rows) - priced,
        "kwh": _emit_kwh(sum_kwh) if some else None,
        "energy_eur": _emit_eur(sum_energy) if some else None,
        "power_eur": _emit_eur(sum_power) if some else None,
        "total_eur": _emit_eur(sum_energy + sum_power) if some else None,
    }
    snaps = daily_body["snapshots"]
    return {
        "schema_version": SCHEMA_VERSION,
        "source": daily_body["source"],
        "tz": daily_body["tz"],
        "as_of": daily_body["as_of"],
        "as_of_t": daily_body["as_of_t"],
        "today": daily_body["today"],
        "days_requested": daily_body["days_requested"],
        "prices": {
            "energy_eur_per_kwh": float(EDP_ENERGY_EUR_PER_KWH),
            "power_eur_per_day": float(EDP_POWER_EUR_PER_DAY),
            "source": "bill_check",
            "vat_included": False,
            "rounding": ROUNDING,
        },
        "snapshots": {
            "count": snaps["count"],
            "first_day": snaps["first_day"],
            "last_day": snaps["last_day"],
            "retention_days": snaps["retention_days"],
        },
        "days": rows,
        "totals": totals,
    }
