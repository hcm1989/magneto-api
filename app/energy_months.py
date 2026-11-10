"""v1.64 — calendar-month kWh from Lisbon-midnight energy_wh snapshots.

Pure builder. No I/O, no MQTT, no persistence. The caller reads the clock
once and passes ``now``; this module does not read it again.
"""

from datetime import date, datetime, timedelta, timezone

from app.energy_today import iso_offset, kwh_tenths, local_day_bounds

SCHEMA_VERSION = 1
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
RETENTION_DAYS = 400  # same bound as energy_snapshots.RETENTION_DAYS; not imported
REASON_MISSING = "missing snapshot"
REASON_DECREASED = "counter decreased"


def _shift_month(year, month, delta):
    idx = year * 12 + (month - 1) + delta
    shifted, month_index = divmod(idx, 12)
    return shifted, month_index + 1


def _month_start(year, month):
    return date(year, month, 1)


def _next_month_start(year, month):
    if month == 12:
        return date(year + 1, 1, 1)
    return date(year, month + 1, 1)


def _snap_payload(day, snap):
    """Snap.to_dict() plus the snapshot's date, as bill-check does."""
    body = snap.to_dict()
    body["date"] = day.isoformat()
    return body


def _visible(snaps, today_s):
    """Drop keys after today. Future keys stay stored; they are hidden on read."""
    return {key: snap for key, snap in snaps.items() if isinstance(key, str) and key <= today_s}


def _blank_row(year, month, start, end_day, days_in_month):
    return {
        "month": f"{year:04d}-{month:02d}",
        "start_day": start.isoformat(),
        "end_day": end_day.isoformat(),
        "days_in_month": days_in_month,
        "days_covered": None,
        "status": "unknown",
        "reason": None,
        "snap_start": None,
        "snap_end": None,
        "wh": None,
        "kwh": None,
    }


def _with_delta(row, snap_start, snap_end, start, end, status):
    wh0 = int(snap_start.wh)
    wh1 = int(snap_end.wh)
    if wh1 < wh0:
        row["status"] = "unknown"
        row["reason"] = REASON_DECREASED
        return row
    wh = wh1 - wh0
    row["wh"] = wh
    row["kwh"] = float(kwh_tenths(wh))
    row["days_covered"] = (end - start).days
    row["status"] = status
    row["reason"] = None
    return row


def _one_month(year, month, today, snaps):
    start = _month_start(year, month)
    end_exclusive = _next_month_start(year, month)
    end_day = end_exclusive - timedelta(days=1)
    days_in_month = (end_exclusive - start).days
    row = _blank_row(year, month, start, end_day, days_in_month)
    start_key = start.isoformat()
    end_key = end_exclusive.isoformat()
    today_key = today.isoformat()
    snap_start = snaps.get(start_key)
    if snap_start is not None:
        row["snap_start"] = _snap_payload(start, snap_start)

    # Past month: the closing midnight is today or earlier.
    if end_key <= today_key:
        snap_end = snaps.get(end_key)
        if snap_end is not None:
            row["snap_end"] = _snap_payload(end_exclusive, snap_end)
        if snap_start is None:
            row["status"] = "unknown"
            row["reason"] = REASON_MISSING
            return row
        if end_key == today_key and snap_end is None:
            row["status"] = "pending"
            row["reason"] = None
            return row
        if snap_end is None:
            row["status"] = "unknown"
            row["reason"] = REASON_MISSING
            return row
        status = "partial" if (bool(snap_start.late) or bool(snap_end.late)) else "ok"
        return _with_delta(row, snap_start, snap_end, start, end_exclusive, status)

    # Current month. S is today or earlier, and the closing midnight is still ahead.
    if snap_start is None and start_key == today_key:
        row["status"] = "pending"
        row["reason"] = None
        return row
    if snap_start is None:
        row["status"] = "unknown"
        row["reason"] = REASON_MISSING
        return row
    in_span = [key for key in snaps if start_key <= key <= today_key]
    latest_key = max(in_span)
    snap_end = snaps[latest_key]
    latest = date.fromisoformat(latest_key)
    row["snap_end"] = _snap_payload(latest, snap_end)
    # A late flag stays on the snap objects. It does not change in_progress.
    return _with_delta(row, snap_start, snap_end, start, latest, "in_progress")


def build_months(snaps, *, now, tz, months):
    """Calendar months ending at the local month of ``now``, oldest first.

    Returns None when no non-future snapshot exists (the route answers 503).
    ``snaps`` is one copy of the stored map, including future keys.
    """
    _day_start, _next_day, today_key = local_day_bounds(tz, now)
    today = date.fromisoformat(today_key)
    visible = _visible(snaps, today_key)
    if not visible:
        return None
    keys = sorted(visible)
    year, month = today.year, today.month
    count = int(months)
    rows = []
    for back in range(count - 1, -1, -1):
        row_year, row_month = _shift_month(year, month, -back)
        rows.append(_one_month(row_year, row_month, today, visible))
    totals = {
        "months_ok": 0,
        "months_partial": 0,
        "months_unknown": 0,
        "months_pending": 0,
        "months_in_progress": 0,
    }
    for row in rows:
        slot = "months_" + row["status"]
        totals[slot] = totals[slot] + 1
    as_of = datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone(tz)
    tz_name = tz.key if getattr(tz, "key", None) else str(tz)
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": tz_name,
        "as_of": iso_offset(as_of),
        "as_of_t": round(float(now), 3),
        "today": today_key,
        "months_requested": count,
        "snapshots": {
            "count": len(keys),
            "first_day": keys[0],
            "last_day": keys[-1],
            "retention_days": RETENTION_DAYS,
        },
        "months": rows,
        "totals": totals,
    }
