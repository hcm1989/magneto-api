"""v1.89 - kWh between two local calendar dates from the Lisbon-midnight energy_wh snapshots.

Pure builder. No I/O, no MQTT, no persistence, no clock: the caller reads the clock once and
passes ``now``; ``snaps`` is one copy of the stored map (app.energy_snapshots.get_snapshots()).

The window is the local calendar days start..end, both inclusive, in MAGNETO_TZ. As instants it is
the half-open span [local midnight of start, local midnight of end + 1). Its two boundary readings
are the stored snapshots keyed ``start`` and ``end + 1`` (the bill-check rule, app/bill_check.py:251,
:276, :283-284). There is no interpolation and no nearest-sample fallback: a missing boundary
snapshot gives ``pending`` or ``unknown``, never a number.

Status, checked in this order (the bill-check order, app/bill_check.py:311-334):
  unknown / missing snapshot   start snapshot absent and start < today
  pending                      end + 1 > today, or end + 1 == today and its snapshot is absent
  unknown / missing snapshot   a boundary snapshot is absent
  unknown / counter decreased  any stored snapshot in [start, end + 1] is lower than the one before it
  partial                      a boundary snapshot is late
  ok                           otherwise
kWh is the boundary Wh delta at 0.1 kWh, half-up (app.energy_today.kwh_tenths, the same tenths as
/energy/bill-check our_kwh).
"""

from datetime import date, datetime, timedelta, timezone

from app.bill_check import DATE_MAX, DATE_MIN, MAX_PERIOD_DAYS, _parse_date
from app.energy_today import iso_offset, kwh_tenths, local_day_bounds

SCHEMA_VERSION = 1
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
RETENTION_DAYS = 400  # same bound as energy_snapshots.RETENTION_DAYS; not imported
REASON_MISSING = "missing snapshot"
REASON_DECREASED = "counter decreased"


def parse_window(start_s, end_s):
    """(start, end) dates, or ValueError with the bill-check reason text (app/bill_check.py:233-256).

    Same DATE_RE / DATE_MIN / DATE_MAX / MAX_PERIOD_DAYS objects as bill-check; no bills.json I/O.
    """
    start = _parse_date(start_s)
    end = _parse_date(end_s)
    if start is None or end is None:
        raise ValueError("bad date")
    if start < DATE_MIN or end > DATE_MAX or start > DATE_MAX or end < DATE_MIN:
        raise ValueError("date out of bounds")
    if end < start:
        raise ValueError("end before start")
    if (end - start).days + 1 > MAX_PERIOD_DAYS:
        raise ValueError("period too long")
    return start, end


def _snap_payload(day, snap):
    """Snap.to_dict() plus the snapshot's date, as bill-check and /energy/months do."""
    if snap is None:
        return None
    body = snap.to_dict()
    body["date"] = day.isoformat()
    return body


def _decreased(visible, start_key, end_key):
    """True when any stored snapshot in [start_key, end_key] is lower than the previous one."""
    keys = sorted(key for key in visible if start_key <= key <= end_key)
    for prev_key, key in zip(keys, keys[1:]):
        if int(visible[key].wh) < int(visible[prev_key].wh):
            return True
    return False


def _status(start, end_plus_1, today, snap_start, snap_end, visible):
    if snap_start is None and start < today:
        return "unknown", REASON_MISSING
    if end_plus_1 > today:
        return "pending", None
    if end_plus_1 == today and snap_end is None:
        return "pending", None
    if snap_start is None or snap_end is None:
        return "unknown", REASON_MISSING
    if _decreased(visible, start.isoformat(), end_plus_1.isoformat()):
        return "unknown", REASON_DECREASED
    if bool(snap_start.late) or bool(snap_end.late):
        return "partial", None
    return "ok", None


def build_window(snaps, *, now, tz, start, end):
    """One window body, or None when no non-future snapshot exists (the route answers 503).

    ``start`` and ``end`` are validated ``date`` objects (start <= end); the route checks them.
    """
    _day_start, _next_day, today_key = local_day_bounds(tz, now)
    today = date.fromisoformat(today_key)
    visible = {key: snap for key, snap in snaps.items() if isinstance(key, str) and key <= today_key}
    if not visible:
        return None
    keys = sorted(visible)
    end_plus_1 = end + timedelta(days=1)
    snap_start = visible.get(start.isoformat())
    snap_end = visible.get(end_plus_1.isoformat())
    status, reason = _status(start, end_plus_1, today, snap_start, snap_end, visible)
    wh = None
    kwh = None
    if status in ("ok", "partial"):
        wh = int(snap_end.wh) - int(snap_start.wh)
        kwh = float(kwh_tenths(wh))
    late = any(bool(s.late) for s in (snap_start, snap_end) if s is not None)
    as_of = datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone(tz)
    tz_name = tz.key if getattr(tz, "key", None) else str(tz)
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": tz_name,
        "as_of": iso_offset(as_of),
        "as_of_t": round(float(now), 3),
        "today": today_key,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "days": (end - start).days + 1,
        "status": status,
        "reason": reason,
        "snap_start": _snap_payload(start, snap_start),
        "snap_end": _snap_payload(end_plus_1, snap_end),
        "late": late,
        "wh": wh,
        "kwh": kwh,
        "snapshots": {
            "count": len(keys),
            "first_day": keys[0],
            "last_day": keys[-1],
            "retention_days": RETENTION_DAYS,
        },
    }
