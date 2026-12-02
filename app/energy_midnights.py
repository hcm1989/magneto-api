"""v1.83 - per-day Lisbon-midnight energy_wh readings (the bill-check / months snapshots).

Pure builder. No I/O, no MQTT, no persistence, no clock: the caller reads the clock
once and passes ``now``. Future-dated keys stay stored and are hidden on read, as in
energy_snapshots.get_snap and energy_months._visible.
"""

from datetime import date, datetime, timedelta, timezone

from app.energy_today import iso_offset

SCHEMA_VERSION = 1
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
RETENTION_DAYS = 400  # same bound as energy_snapshots.RETENTION_DAYS; not imported


def build_midnights(snaps, *, now, tz, days):
    """-> body, or None when no non-future snapshot is stored."""
    as_of = datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone(tz)
    today = as_of.date()
    today_key = today.isoformat()
    visible = {k: s for k, s in snaps.items() if isinstance(k, str) and k <= today_key}
    if not visible:
        return None
    keys = sorted(visible)
    rows = []
    present = late = 0
    for i in range(days - 1, -1, -1):
        key = (today - timedelta(days=i)).isoformat()
        snap = visible.get(key)
        if snap is None:
            rows.append({"date": key, "wh": None, "kwh": None, "t": None, "late": None})
            continue
        body = snap.to_dict(getattr(tz, "key", None))
        present += 1
        late += 1 if body["late"] else 0
        rows.append({
            "date": key,
            "wh": int(body["wh"]),
            "kwh": round(int(body["wh"]) / 1000, 3),
            "t": body["t"],
            "late": bool(body["late"]),
        })
    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "tz": getattr(tz, "key", str(tz)),
        "as_of": iso_offset(as_of),
        "as_of_t": round(float(now), 3),
        "today": today_key,
        "days_requested": days,
        "stored": {
            "count": len(keys),
            "first_day": keys[0],
            "last_day": keys[-1],
            "retention_days": RETENTION_DAYS,
        },
        "days": rows,
        "totals": {"present": present, "missing": days - present, "late": late},
    }
