"""v1.101 - EUR for one local calendar window: the /energy/window body priced at the locked EDP tariff.

Pure builder. No I/O, no MQTT, no persistence, no clock: the caller builds the window body
(app.energy_window.build_window) and passes it in.

ONE rounding rule, the bill-check rule (app.bill_check.eur_for):
  energy_eur = round_half_up(kwh x 0.1638, 0.01)   (kwh = the window's own 0.1 kWh value)
  power_eur  = round_half_up(days x 0.2833, 0.01)  (days = the inclusive calendar day count)
  total_eur  = energy_eur + power_eur
so a priced window equals eur_for(kwh, days) and equals /energy/bill-check our_eur for the same period.
Nothing is re-priced or re-rounded from the raw sum.

ok and partial windows are priced (partial keeps status "partial" and late True). pending and
unknown windows, or a window whose days count is 0, have all three EUR fields null, never 0.00.
snap_start and snap_end are kept verbatim from the window body. Tariff: no VAT.
"""

from decimal import Decimal

from app.bill_check import (
    EDP_ENERGY_EUR_PER_KWH,
    EDP_POWER_EUR_PER_DAY,
    _emit_eur,
    _r2,
)

SCHEMA_VERSION = 1
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
ROUNDING = "half-up to 0.01: energy = kwh x price, power = days x price, total = energy + power"


def build_window_cost(window_body):
    """-> the /energy/window body with priced, EUR fields, and the prices block added."""
    energy_eur = None
    power_eur = None
    total_eur = None
    priced = False
    if window_body["wh"] is None or not window_body["days"]:
        priced = False
    else:
        kwh = Decimal(str(window_body["kwh"]))
        energy = _r2(kwh * EDP_ENERGY_EUR_PER_KWH)
        power = _r2(Decimal(int(window_body["days"])) * EDP_POWER_EUR_PER_DAY)
        energy_eur = _emit_eur(energy)
        power_eur = _emit_eur(power)
        total_eur = _emit_eur(energy + power)
        priced = True
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": window_body["tz"],
        "as_of": window_body["as_of"],
        "as_of_t": window_body["as_of_t"],
        "today": window_body["today"],
        "start": window_body["start"],
        "end": window_body["end"],
        "days": window_body["days"],
        "status": window_body["status"],
        "reason": window_body["reason"],
        "late": window_body["late"],
        "priced": priced,
        "wh": window_body["wh"],
        "kwh": window_body["kwh"],
        "energy_eur": energy_eur,
        "power_eur": power_eur,
        "total_eur": total_eur,
        "prices": {
            "energy_eur_per_kwh": float(EDP_ENERGY_EUR_PER_KWH),
            "power_eur_per_day": float(EDP_POWER_EUR_PER_DAY),
            "source": "bill_check",
            "vat_included": False,
            "rounding": ROUNDING,
        },
        "snap_start": window_body["snap_start"],
        "snap_end": window_body["snap_end"],
        "snapshots": window_body["snapshots"],
    }
