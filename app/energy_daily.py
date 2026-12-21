"""v1.104 - per-day kWh for the last N local calendar days from the Lisbon-midnight energy_wh snapshots.

Pure builder. No I/O, no MQTT, no persistence, no clock: the caller reads the clock once and
passes ``now``; ``snaps`` is one copy of the stored map (app.energy_snapshots.get_snapshots()).

Each row is one local calendar day D in MAGNETO_TZ. As instants the day is the half-open span
[local midnight of D, local midnight of D + 1). Its two boundary readings are the stored snapshots
keyed ``D`` and ``D + 1`` (the /energy/window rule with start = end = D, app/energy_window.py:71-106).
There is no interpolation and no nearest-sample fallback: a missing boundary snapshot gives
``pending`` or ``unknown``, never a number.

Status, checked in this order (the /energy/window order for a one-day window):
  unknown / missing snapshot   start snapshot absent and D < today
  pending                      D + 1 > today, or D + 1 == today and its snapshot is absent
  unknown / missing snapshot   a boundary snapshot is absent
  unknown / counter decreased  the D + 1 reading is lower than the D reading
  partial                      a boundary snapshot is late
  ok                           otherwise
kWh is the boundary Wh delta at 0.1 kWh, half-up (app.energy_today.kwh_tenths).
"""

from datetime import date, datetime, timedelta, timezone

from app.energy_today import iso_offset, kwh_tenths, local_day_bounds

SCHEMA_VERSION = 1
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
RETENTION_DAYS = 400  # same bound as energy_snapshots.RETENTION_DAYS; not imported
REASON_MISSING = "missing snapshot"
REASON_DECREASED = "counter decreased"
STATUSES = ("ok", "partial", "unknown", "pending")


def _status(day, today, snap_start, snap_end):
    """Window status for start = end = ``day`` (app/energy_window.py:71-84)."""
    end_plus_1 = day + timedelta(days=1)
    if snap_start is None and day < today:
        return "unknown", REASON_MISSING
    if end_plus_1 > today:
        return "pending", None
    if end_plus_1 == today and snap_end is None:
        return "pending", None
    if snap_start is None or snap_end is None:
        return "unknown", REASON_MISSING
    if int(snap_end.wh) < int(snap_start.wh):
        return "unknown", REASON_DECREASED
    if bool(snap_start.late) or bool(snap_end.late):
        return "partial", None
    return "ok", None


def _one_day(day, today, visible):
    snap_start = visible.get(day.isoformat())
    snap_end = visible.get((day + timedelta(days=1)).isoformat())
    status, reason = _status(day, today, snap_start, snap_end)
    wh = None
    kwh = None
    if status in ("ok", "partial"):
        wh = int(snap_end.wh) - int(snap_start.wh)
        kwh = float(kwh_tenths(wh))
    late = any(bool(s.late) for s in (snap_start, snap_end) if s is not None)
    return {
        "day": day.isoformat(),
        "status": status,
        "reason": reason,
        "late": late,
        "wh": wh,
        "kwh": kwh,
    }


def build_daily(snaps, *, now, tz, days):
    """Per-day kWh ending at the local date of ``now``, oldest first.

    Returns None when no non-future snapshot exists (the route answers 503).
    ``snaps`` is one copy of the stored map, including future keys (hidden here).
    """
    _day_start, _next_day, today_key = local_day_bounds(tz, now)
    today = date.fromisoformat(today_key)
    visible = {key: snap for key, snap in snaps.items() if isinstance(key, str) and key <= today_key}
    if not visible:
        return None
    keys = sorted(visible)
    count = int(days)
    rows = []
    totals = {"days_" + name: 0 for name in STATUSES}
    for back in range(count - 1, -1, -1):
        row = _one_day(today - timedelta(days=back), today, visible)
        rows.append(row)
        totals["days_" + row["status"]] += 1
    as_of = datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone(tz)
    tz_name = getattr(tz, "key", None) or "Europe/Lisbon"
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": tz_name,
        "as_of": iso_offset(as_of),
        "as_of_t": round(float(now), 3),
        "today": today_key,
        "days_requested": count,
        "snapshots": {
            "count": len(keys),
            "first_day": keys[0],
            "last_day": keys[-1],
            "retention_days": RETENTION_DAYS,
        },
        "days": rows,
        "totals": totals,
    }
