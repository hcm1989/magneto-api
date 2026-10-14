"""v0.85 — sealed Lisbon day Wh ring for GET /telemetry/mystique/energy/days.

Optional state.json key ``energy_days`` (schema_version stays 1).
Sealed on Lisbon day-open; one-time/idempotent backfill from energy_snapshots
never overwrites a sealed row. Dense window: missing → wh/kwh null, partial true.
"""
from __future__ import annotations

import logging
import math
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any

from app.energy_today import (
    iso_offset,
    kwh_tenths,
    load_zone,
    local_day_bounds,
    magneto_tz_name,
    wall_time,
)

log = logging.getLogger("magneto_api.energy_days")

MAX_SEALED_DAYS = 62
_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# day_iso -> {"wh": int, "partial": bool}
_days: dict[str, dict[str, Any]] = {}
_tz_name: str | None = None


def reset_for_tests() -> None:
    global _days, _tz_name
    _days = {}
    _tz_name = None


def _as_nonneg_int(x: object) -> int | None:
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return None
    if not math.isfinite(float(x)):
        return None
    try:
        i = int(x)
    except (OverflowError, ValueError, TypeError):
        return None
    if i < 0:
        return None
    return i


def _valid_day_iso(s: object) -> str | None:
    if not isinstance(s, str) or not _DAY_RE.match(s):
        return None
    try:
        date.fromisoformat(s)
    except ValueError:
        return None
    return s


def _trim() -> None:
    global _days
    if len(_days) <= MAX_SEALED_DAYS:
        return
    for k in sorted(_days.keys())[: len(_days) - MAX_SEALED_DAYS]:
        del _days[k]


def seal_day(day_iso: str, wh: int, partial: bool) -> None:
    """Authoritative seal/overwrite for a closed Lisbon day (day-open path)."""
    global _tz_name
    d = _valid_day_iso(day_iso)
    if d is None:
        return
    _days[d] = {"wh": max(0, int(wh)), "partial": bool(partial)}
    if _tz_name is None:
        _tz_name = magneto_tz_name()
    _trim()


def get_sealed(day_iso: str) -> dict[str, Any] | None:
    row = _days.get(day_iso)
    if row is None:
        return None
    return {"wh": int(row["wh"]), "partial": bool(row["partial"])}


def sealed_count() -> int:
    return len(_days)


def backfill_from_snapshots() -> int:
    """Fill gaps from consecutive midnight snaps. Never overwrites sealed rows.

    Day D consumption ≈ snap[D+1].wh − snap[D].wh; partial if either late.
    Idempotent. Returns number of newly sealed days.
    """
    global _tz_name
    from app import energy_snapshots as esnap

    snaps = esnap.get_snapshots()
    if not snaps:
        return 0
    tz = load_zone()
    today = None
    if tz is not None:
        _s, _n, today = local_day_bounds(tz)
    keys = sorted(snaps.keys())
    added = 0
    for i in range(len(keys) - 1):
        d0 = keys[i]
        d1 = keys[i + 1]
        # Only consecutive calendar days
        try:
            if (date.fromisoformat(d1) - date.fromisoformat(d0)).days != 1:
                continue
        except ValueError:
            continue
        if today is not None and d0 >= today:
            continue  # never seal today/future from snaps
        if d0 in _days:
            continue  # never overwrite
        wh0 = int(snaps[d0].wh)
        wh1 = int(snaps[d1].wh)
        if wh1 < wh0:
            continue
        partial = bool(snaps[d0].late) or bool(snaps[d1].late)
        _days[d0] = {"wh": wh1 - wh0, "partial": partial}
        added += 1
    if added and _tz_name is None:
        _tz_name = magneto_tz_name()
    _trim()
    return added


def export_for_persist() -> dict[str, Any] | None:
    if not _days:
        return None
    days_out: dict[str, Any] = {}
    for day_iso in sorted(_days.keys())[-MAX_SEALED_DAYS:]:
        row = _days[day_iso]
        days_out[day_iso] = {
            "wh": int(row["wh"]),
            "partial": bool(row["partial"]),
        }
    return {
        "tz": _tz_name or magneto_tz_name(),
        "days": days_out,
    }


def import_from_persist(data: object) -> None:
    """Restore sealed days; drop junk. Never raises. Then best-effort snap backfill."""
    global _days, _tz_name
    if not isinstance(data, dict):
        log.warning("state: energy_days section dropped (wrong type)")
        return
    try:
        tz_name = data.get("tz")
        if tz_name is not None:
            tz_name = str(tz_name)
        days_in = data.get("days")
        if days_in is None:
            days_in = {}
        if not isinstance(days_in, dict):
            raise TypeError("days")
        tz = load_zone()
        today = None
        if tz is not None:
            _s, _n, today = local_day_bounds(tz)
        new_days: dict[str, dict[str, Any]] = {}
        # Last-wins for duplicate keys (dict iteration order)
        for raw_key, body in days_in.items():
            day_iso = _valid_day_iso(raw_key)
            if day_iso is None:
                continue
            if today is not None and day_iso > today:
                continue  # skip future
            if not isinstance(body, dict):
                continue
            wh_raw = body.get("wh")
            if isinstance(wh_raw, str):
                try:
                    wh_raw = float(wh_raw.strip())
                except ValueError:
                    continue
            wh_i = _as_nonneg_int(wh_raw)
            if wh_i is None:
                continue
            # Missing partial → true (never claim complete)
            if "partial" not in body:
                partial = True
            else:
                p = body.get("partial")
                if not isinstance(p, bool):
                    continue
                partial = p
            new_days[day_iso] = {"wh": wh_i, "partial": partial}
        _days = new_days
        _tz_name = tz_name
        _trim()
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        log.warning("state: energy_days section dropped (%s)", type(exc).__name__)
        _days = {}
        _tz_name = None
    # Idempotent gap fill (never overwrites what we just loaded)
    try:
        backfill_from_snapshots()
    except Exception as exc:  # noqa: BLE001
        log.warning("energy_days backfill isolated: %s", type(exc).__name__)


def snapshot_days(
    current_raw_wh: float | None, days_n: int
) -> dict[str, Any] | None:
    """Build GET /energy/days body, or None if no live day baseline yet."""
    from app import energy_hours as eh
    from app import energy_today as et

    if current_raw_wh is not None:
        if not isinstance(current_raw_wh, (int, float)) or not math.isfinite(
            float(current_raw_wh)
        ):
            return None
    tz = load_zone()
    if tz is None:
        return None
    tz_name = magneto_tz_name()
    now = wall_time()
    day_start, _nxt, today_iso = local_day_bounds(tz, now)
    st = et.get_state()
    if st is None or st.day != today_iso or st.tz != tz_name:
        return None
    if current_raw_wh is None:
        return None

    # Best-effort backfill each read (idempotent, never overwrites seals)
    try:
        backfill_from_snapshots()
    except Exception:  # noqa: BLE001
        pass

    n = max(1, min(int(days_n), 31))
    today_d = date.fromisoformat(today_iso)
    # Live today via same path as snapshot_today (pending/coarse masks)
    live = et.snapshot_today(current_raw_wh)
    if live is None:
        return None
    # Recover integer wh for today: prefer last_live after masks
    snap_q = et.quantize_wh(float(current_raw_wh))
    pending = et._pending_wh  # noqa: SLF001 — intentional for exact Wh
    if pending is not None and st.last_live_wh is not None:
        today_wh = max(0, int(st.last_live_wh) - int(st.start_wh))
    else:
        # coarse mask same as snapshot_today
        qq = int(snap_q)
        if (
            et.fine_seen()
            and st.last_live_wh is not None
            and qq % et.OLD_GRID_WH == 0
            and qq == (int(st.last_live_wh) // et.OLD_GRID_WH) * et.OLD_GRID_WH
            and qq < int(st.last_live_wh)
        ):
            qq = int(st.last_live_wh)
        today_wh = max(0, int(qq) - int(st.start_wh))

    yday_iso = (today_d - timedelta(days=1)).isoformat()
    rows: list[dict[str, Any]] = []
    for i in range(n - 1, -1, -1):
        d = (today_d - timedelta(days=i)).isoformat()
        d_start = datetime(
            *map(int, d.split("-")), 0, 0, 0, tzinfo=tz
        )
        try:
            dst_hours = len(eh.list_hour_starts(d, tz))
        except Exception:  # noqa: BLE001
            dst_hours = 24

        is_today = d == today_iso
        wh: int | None
        partial: bool
        if is_today:
            wh = today_wh
            partial = bool(live["partial"])
        elif d == yday_iso and st.yesterday_start_wh is not None:
            wh = max(0, int(st.start_wh) - int(st.yesterday_start_wh))
            partial = (
                bool(st.yesterday_partial)
                if st.yesterday_partial is not None
                else True
            )
        else:
            sealed = _days.get(d)
            if sealed is None:
                wh = None
                partial = True
            else:
                wh = int(sealed["wh"])
                partial = bool(sealed["partial"])

        kwh = None if wh is None else float(kwh_tenths(wh))
        rows.append(
            {
                "day": d,
                "day_start": iso_offset(d_start),
                "wh": wh,
                "kwh": kwh,
                "partial": partial,
                "dst_hours": int(dst_hours),
                "today": is_today,
                "in_progress": is_today,
            }
        )

    as_of = datetime.fromtimestamp(now, tz=timezone.utc).astimezone(tz)
    return {
        "tz": tz_name,
        "as_of": iso_offset(as_of),
        "days_requested": n,
        "days": rows,
    }
