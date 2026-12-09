"""v1.95 - ISO-8601 calendar-week kWh from the Lisbon-midnight energy_wh snapshots.

Pure builder. No I/O, no MQTT, no persistence, no clock: the caller reads the clock once and
passes ``now``; ``snaps`` is one copy of the stored map (app.energy_snapshots.get_snapshots()).

A week is the ISO-8601 week in MAGNETO_TZ (default Europe/Lisbon): local days Monday..Sunday,
labelled with the ISO week-numbering year and week, "YYYY-Www" (2026-W53 is Mon 2026-12-28 ..
Sun 2027-01-03; 2025-W01 starts Mon 2024-12-30). As instants it is the half-open span
[local Monday 00:00, next local Monday 00:00), 167 h or 169 h in a DST week, always 7 days.
Its two readings are the stored snapshots keyed Monday and next Monday (the /energy/months
rule with Monday for the 1st, app/energy_months.py:78-109). No interpolation, no nearest-sample
fallback: a missing boundary gives ``pending`` or ``unknown``, never a number.

Status (the /energy/months status set, app/energy_months.py:91-126):
  past week (next Monday <= today):
    unknown / missing snapshot   Monday snapshot absent
    pending                      next Monday is today and its snapshot is not stored yet
    unknown / missing snapshot   next-Monday snapshot absent
  current week (next Monday > today):
    pending                      Monday is today and its snapshot is not stored yet
    unknown / missing snapshot   Monday snapshot absent
    in_progress                  closed at the newest stored snapshot on or before today
  then, for a week with both readings:
    unknown / counter decreased  any stored snapshot from Monday to the closing key is lower than the one before it
    partial                      past week with a late boundary snapshot
    ok                           otherwise
kWh is the boundary Wh delta at 0.1 kWh, half-up (app.energy_today.kwh_tenths).
"""

from datetime import date, datetime, timedelta, timezone

from app.energy_today import iso_offset, kwh_tenths, local_day_bounds

SCHEMA_VERSION = 1
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
RETENTION_DAYS = 400  # same bound as energy_snapshots.RETENTION_DAYS; not imported
DAYS_IN_WEEK = 7
REASON_MISSING = "missing snapshot"
REASON_DECREASED = "counter decreased"
STATUSES = ("ok", "partial", "unknown", "pending", "in_progress")


def monday_of(day):
    """The ISO week's Monday (date.weekday(): Monday is 0)."""
    return day - timedelta(days=day.weekday())


def week_label(monday):
    """ISO week-numbering year and week, "YYYY-Www" (never the calendar year)."""
    iso_year, iso_week, _weekday = monday.isocalendar()
    return f"{iso_year:04d}-W{iso_week:02d}"


def _snap_payload(day, snap):
    """Snap.to_dict() plus the snapshot's date, as /energy/months and /energy/window do."""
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


def _blank_row(monday):
    return {
        "week": week_label(monday),
        "start_day": monday.isoformat(),
        "end_day": (monday + timedelta(days=DAYS_IN_WEEK - 1)).isoformat(),
        "days_in_week": DAYS_IN_WEEK,
        "days_covered": None,
        "status": "unknown",
        "reason": None,
        "snap_start": None,
        "snap_end": None,
        "wh": None,
        "kwh": None,
    }


def _close(row, visible, monday, close_day, snap_start, snap_end, status):
    start_key = monday.isoformat()
    close_key = close_day.isoformat()
    if _decreased(visible, start_key, close_key):
        row["status"] = "unknown"
        row["reason"] = REASON_DECREASED
        return row
    wh = int(snap_end.wh) - int(snap_start.wh)
    row["wh"] = wh
    row["kwh"] = float(kwh_tenths(wh))
    row["days_covered"] = (close_day - monday).days
    row["status"] = status
    row["reason"] = None
    return row


def _one_week(monday, today, visible):
    next_monday = monday + timedelta(days=DAYS_IN_WEEK)
    row = _blank_row(monday)
    start_key = monday.isoformat()
    end_key = next_monday.isoformat()
    today_key = today.isoformat()
    snap_start = visible.get(start_key)
    if snap_start is not None:
        row["snap_start"] = _snap_payload(monday, snap_start)

    # Past week: the closing Monday midnight is today or earlier.
    if end_key <= today_key:
        snap_end = visible.get(end_key)
        if snap_end is not None:
            row["snap_end"] = _snap_payload(next_monday, snap_end)
        if snap_start is None:
            row["reason"] = REASON_MISSING
            return row
        if end_key == today_key and snap_end is None:
            row["status"] = "pending"
            return row
        if snap_end is None:
            row["reason"] = REASON_MISSING
            return row
        status = "partial" if (bool(snap_start.late) or bool(snap_end.late)) else "ok"
        return _close(row, visible, monday, next_monday, snap_start, snap_end, status)

    # Current week: Monday is today or earlier, and the closing Monday is still ahead.
    if snap_start is None and start_key == today_key:
        row["status"] = "pending"
        return row
    if snap_start is None:
        row["reason"] = REASON_MISSING
        return row
    latest_key = max(key for key in visible if start_key <= key <= today_key)
    latest = date.fromisoformat(latest_key)
    snap_end = visible[latest_key]
    row["snap_end"] = _snap_payload(latest, snap_end)
    # A late flag stays on the snap objects. It does not change in_progress (as /energy/months).
    return _close(row, visible, monday, latest, snap_start, snap_end, "in_progress")


def build_weeks(snaps, *, now, tz, weeks):
    """ISO weeks ending at the local week of ``now``, oldest first.

    Returns None when no non-future snapshot exists (the route answers 503).
    ``snaps`` is one copy of the stored map, including future keys (hidden here).
    """
    _day_start, _next_day, today_key = local_day_bounds(tz, now)
    today = date.fromisoformat(today_key)
    visible = {key: snap for key, snap in snaps.items() if isinstance(key, str) and key <= today_key}
    if not visible:
        return None
    keys = sorted(visible)
    this_monday = monday_of(today)
    count = int(weeks)
    rows = []
    for back in range(count - 1, -1, -1):
        rows.append(_one_week(this_monday - timedelta(days=DAYS_IN_WEEK * back), today, visible))
    totals = {"weeks_" + name: 0 for name in STATUSES}
    for row in rows:
        totals["weeks_" + row["status"]] += 1
    as_of = datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone(tz)
    tz_name = tz.key if getattr(tz, "key", None) else str(tz)
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": tz_name,
        "as_of": iso_offset(as_of),
        "as_of_t": round(float(now), 3),
        "today": today_key,
        "weeks_requested": count,
        "snapshots": {
            "count": len(keys),
            "first_day": keys[0],
            "last_day": keys[-1],
            "retention_days": RETENTION_DAYS,
        },
        "weeks": rows,
        "totals": totals,
    }
