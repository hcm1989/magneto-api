"""v1.98 - EUR per ISO-8601 calendar week: the /energy/weeks rows priced at the locked EDP tariff.

Pure builder. No I/O, no MQTT, no persistence, no clock: the caller builds the weeks body
(app.energy_weeks.build_weeks) and passes it in.

ONE rounding rule, the bill-check rule (README.md:80, app.bill_check.eur_for): per row,
  energy_eur = round_half_up(kwh x 0.1638, 0.01)   (kwh = the row's own 0.1 kWh value)
  power_eur  = round_half_up(days x 0.2833, 0.01)  (days = the row's days_covered)
  total_eur  = energy_eur + power_eur
so a row equals eur_for(kwh, days) and equals /energy/bill-check our_eur for the same period.
Totals are sums of the already rounded row values; nothing is re-priced or re-rounded.

A row with kWh (ok / partial / in_progress) is priced over the span the kWh covers
(days_covered = days between its two bounding snapshots). A row without kWh (pending /
unknown), or one that covers 0 days, has all three EUR fields null. Tariff: no VAT.

totals status counts follow the months/cost order (ok, partial, in_progress, pending, unknown),
not the /energy/weeks totals order.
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
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
ROUNDING = "per week, half-up to 0.01: energy = kwh x price, power = days_covered x price, total = energy + power"


def _price_row(row):
    out = {
        "week": row["week"],
        "start_day": row["start_day"],
        "end_day": row["end_day"],
        "days_in_week": row["days_in_week"],
        "days_covered": row["days_covered"],
        "status": row["status"],
        "reason": row["reason"],
        "wh": row["wh"],
        "kwh": row["kwh"],
        "energy_eur": None,
        "power_eur": None,
        "total_eur": None,
    }
    if row["wh"] is None or not row["days_covered"]:
        return out, None
    kwh = Decimal(str(row["kwh"]))
    energy = _r2(kwh * EDP_ENERGY_EUR_PER_KWH)
    power = _r2(Decimal(int(row["days_covered"])) * EDP_POWER_EUR_PER_DAY)
    out["energy_eur"] = _emit_eur(energy)
    out["power_eur"] = _emit_eur(power)
    out["total_eur"] = _emit_eur(energy + power)
    return out, (kwh, energy, power)


def build_weeks_cost(weeks_body):
    """-> the /energy/weeks body with EUR added per week and in the totals."""
    rows = []
    priced = 0
    sum_kwh = sum_energy = sum_power = Decimal(0)
    for src in weeks_body["weeks"]:
        row, parts = _price_row(src)
        rows.append(row)
        if parts is not None:
            priced += 1
            sum_kwh += parts[0]
            sum_energy += parts[1]
            sum_power += parts[2]
    src_totals = weeks_body["totals"]
    some = priced > 0
    # months/cost order, not the /energy/weeks totals order (ok, partial, unknown, pending, in_progress).
    totals = {
        "weeks_ok": src_totals["weeks_ok"],
        "weeks_partial": src_totals["weeks_partial"],
        "weeks_in_progress": src_totals["weeks_in_progress"],
        "weeks_pending": src_totals["weeks_pending"],
        "weeks_unknown": src_totals["weeks_unknown"],
        "weeks_priced": priced,
        "weeks_unpriced": len(rows) - priced,
        "kwh": _emit_kwh(sum_kwh) if some else None,
        "energy_eur": _emit_eur(sum_energy) if some else None,
        "power_eur": _emit_eur(sum_power) if some else None,
        "total_eur": _emit_eur(sum_energy + sum_power) if some else None,
    }
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": weeks_body["tz"],
        "as_of": weeks_body["as_of"],
        "as_of_t": weeks_body["as_of_t"],
        "today": weeks_body["today"],
        "weeks_requested": weeks_body["weeks_requested"],
        "prices": {
            "energy_eur_per_kwh": float(EDP_ENERGY_EUR_PER_KWH),
            "power_eur_per_day": float(EDP_POWER_EUR_PER_DAY),
            "source": "bill_check",
            "vat_included": False,
            "rounding": ROUNDING,
        },
        "snapshots": weeks_body["snapshots"],
        "weeks": rows,
        "totals": totals,
    }
