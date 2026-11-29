"""v0.80 — hourly energy buckets (Europe/Lisbon), accepted-live only.

Sibling state.json key ``energy_hours`` (schema_version stays 1).
Deltas that span an hour boundary attribute to the later reading's hour.
"""
from __future__ import annotations

import functools
import logging
import math
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from app.energy_today import (
    CARRY_OVER_S,
    iso_offset,
    kwh_tenths,
    load_zone,
    local_day_bounds,
    magneto_tz_name,
    wall_time,
)

log = logging.getLogger("magneto_api.energy_hours")

MAX_BUCKET_ENTRIES = 50  # today + yesterday, DST 25×2
_MAX_DAYS = 2

# day_iso -> start_iso -> {"wh": int, "partial": bool}
_days: dict[str, dict[str, dict[str, Any]]] = {}
_meter_wh: int | None = None
_meter_t: float | None = None
_tz_name: str | None = None

def _as_nonneg_int(x: object) -> int | None:
    """Persist int: reject bool/non-numeric/non-finite before int() (OverflowError-safe)."""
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


def _as_finite_float(x: object) -> float | None:
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return None
    try:
        f = float(x)
    except (OverflowError, ValueError, TypeError):
        return None
    if not math.isfinite(f):
        return None
    return f



def reset_for_tests() -> None:
    global _days, _meter_wh, _meter_t, _tz_name
    _days = {}
    _meter_wh = None
    _meter_t = None
    _tz_name = None

def touch_meter_on_hold(t: float) -> None:
    """Coarse/pending hold: refresh meter time like energy_today last_live_t (no Wh)."""
    global _meter_t
    if _meter_wh is None:
        return
    try:
        _meter_t = float(t)
    except (TypeError, ValueError):
        return



def list_hour_starts(day_iso: str, tz: ZoneInfo) -> list[str]:
    """Local hour-start ISO strings (with offset) for a calendar day — 23/24/25.

    v1.79: pure in (day_iso, tz); memoized. A fresh list per call (callers may mutate).
    """
    return list(_hour_starts_cached(day_iso, tz))


@functools.lru_cache(maxsize=128)
def _hour_starts_cached(day_iso: str, tz: ZoneInfo) -> tuple[str, ...]:
    y, m, d = (int(x) for x in day_iso.split("-"))
    day_start = datetime(y, m, d, 0, 0, 0, tzinfo=tz)
    # Cover the local day via UTC minute walk (DST-safe; catches fold repeats).
    t0 = day_start.astimezone(timezone.utc) - timedelta(hours=3)
    out: list[str] = []
    for i in range(36 * 60):
        utc = t0 + timedelta(minutes=i)
        loc = utc.astimezone(tz)
        if loc.date().isoformat() != day_iso:
            continue
        if loc.minute == 0 and loc.second == 0 and loc.microsecond == 0:
            s = iso_offset(loc)
            if not out or out[-1] != s:
                out.append(s)
    return tuple(out)


def hour_start_for(ts: float, tz: ZoneInfo) -> str:
    loc = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(tz)
    hs = loc.replace(minute=0, second=0, microsecond=0)
    return iso_offset(hs)


def _prune(day_iso: str, yday_iso: str | None) -> None:
    keep = {day_iso}
    if yday_iso:
        keep.add(yday_iso)
    for k in list(_days.keys()):
        if k not in keep:
            del _days[k]
    # Bound entries
    total = sum(len(v) for v in _days.values())
    if total <= MAX_BUCKET_ENTRIES:
        return
    # Drop oldest day first, then earliest starts
    for d in sorted(_days.keys()):
        if d == day_iso:
            continue
        starts = sorted(_days[d].keys())
        while starts and total > MAX_BUCKET_ENTRIES:
            _days[d].pop(starts.pop(0), None)
            total -= 1
        if not _days[d]:
            del _days[d]
    if total > MAX_BUCKET_ENTRIES and day_iso in _days:
        starts = sorted(_days[day_iso].keys())
        while starts and total > MAX_BUCKET_ENTRIES:
            _days[day_iso].pop(starts.pop(0), None)
            total -= 1


def _ensure_bucket(day_iso: str, start: str) -> dict[str, Any]:
    day = _days.setdefault(day_iso, {})
    b = day.get(start)
    if b is None:
        b = {"wh": 0, "partial": False}
        day[start] = b
    return b


def _mark_day_partial(day_iso: str) -> None:
    for b in _days.get(day_iso, {}).values():
        b["partial"] = True


def on_accepted(
    *,
    day_iso: str,
    tz_name: str,
    tz: ZoneInfo,
    q: int,
    t: float,
    absorbed: int,
    rebaseline: bool,
    prev_day_iso: str | None,
    day_open: bool = False,
    baseline_wh: int | None = None,
    day_partial: bool = False,
) -> None:
    """Advance hour buckets from one accepted live reading. Memory only — no I/O."""
    try:
        _on_accepted_inner(
            day_iso=day_iso,
            tz_name=tz_name,
            tz=tz,
            q=q,
            t=t,
            absorbed=absorbed,
            rebaseline=rebaseline,
            prev_day_iso=prev_day_iso,
            day_open=day_open,
            baseline_wh=baseline_wh,
            day_partial=day_partial,
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("energy hours: accept hook failed (%s: %s)", type(exc).__name__, exc)


def _on_accepted_inner(
    *,
    day_iso: str,
    tz_name: str,
    tz: ZoneInfo,
    q: int,
    t: float,
    absorbed: int,
    rebaseline: bool,
    prev_day_iso: str | None,
    day_open: bool,
    baseline_wh: int | None,
    day_partial: bool,
) -> None:
    global _meter_wh, _meter_t, _tz_name

    if _tz_name is not None and _tz_name != tz_name:
        _days.clear()
        _meter_wh = None
        _meter_t = None
    _tz_name = tz_name

    yday = prev_day_iso
    if yday is None:
        y, m, d = (int(x) for x in day_iso.split("-"))
        noon = datetime(y, m, d, 12, 0, 0, tzinfo=tz)
        yday = (noon - timedelta(days=1)).date().isoformat()
    _prune(day_iso, yday)

    start = hour_start_for(t, tz)
    b = _ensure_bucket(day_iso, start)

    if rebaseline:
        # Zero today's prior hours (keep keys, mark partial); attribute q − start_wh
        # into the confirming hour so Σ hours == today Wh after confirm.
        day_map = _days.setdefault(day_iso, {})
        for k in list(day_map.keys()):
            day_map[k] = {"wh": 0, "partial": True}
        base = int(baseline_wh) if baseline_wh is not None else int(q)
        add = max(0, int(q) - base)
        b = _ensure_bucket(day_iso, start)
        b["wh"] = add
        b["partial"] = True
        _meter_wh = int(q)
        _meter_t = float(t)
        return

    # Day open: attribute at most (q - baseline) so absorb/carry match today_kwh;
    # never (q - yesterday_meter), which would phantom-fill the new day.
    if day_open:
        base = int(baseline_wh) if baseline_wh is not None else int(q)
        add = max(0, int(q) - base)
        # absorbed is already folded into baseline_wh by energy_today
        _meter_wh = int(q)
        _meter_t = float(t)
        if add:
            b["wh"] = int(b["wh"]) + add
        if day_partial or add == 0:
            b["partial"] = True
        return

    if _meter_wh is None:
        _meter_wh = int(q)
        _meter_t = float(t)
        b["partial"] = True
        return

    gap = float(t) - float(_meter_t) if _meter_t is not None else 0.0
    raw_delta = int(q) - int(_meter_wh) - max(0, int(absorbed))
    add = max(0, raw_delta)
    _meter_wh = int(q)
    _meter_t = float(t)

    if add:
        b["wh"] = int(b["wh"]) + add
    if gap >= CARRY_OVER_S:
        b["partial"] = True


def export_for_persist() -> dict[str, Any] | None:
    if not _days and _meter_wh is None:
        return None
    days_out: dict[str, Any] = {}
    entries = 0
    for day_iso in sorted(_days.keys())[-_MAX_DAYS:]:
        buckets = []
        for start in sorted(_days[day_iso].keys()):
            if entries >= MAX_BUCKET_ENTRIES:
                break
            b = _days[day_iso][start]
            buckets.append(
                {
                    "start": start,
                    "wh": int(b["wh"]),
                    "partial": bool(b["partial"]),
                }
            )
            entries += 1
        days_out[day_iso] = {"buckets": buckets}
    return {
        "tz": _tz_name or magneto_tz_name(),
        "meter_wh": _meter_wh,
        "meter_t": _meter_t,
        "days": days_out,
    }


def import_from_persist(data: object) -> None:
    """Restore hours; drop on garbage (v0.78 non-finite rules). Never raises."""
    global _days, _meter_wh, _meter_t, _tz_name
    if not isinstance(data, dict):
        log.warning("state: energy_hours section dropped (wrong type)")
        return
    try:
        tz_name = data.get("tz")
        if tz_name is not None:
            tz_name = str(tz_name)
        mw_raw = data.get("meter_wh")
        mt_raw = data.get("meter_t")
        mw: int | None
        mt: float | None
        if mw_raw is None:
            mw = None
        else:
            mw = _as_nonneg_int(mw_raw)
            if mw is None:
                raise ValueError("meter_wh invalid")
        if mt_raw is None:
            mt = None
        else:
            mt = _as_finite_float(mt_raw)
            if mt is None:
                raise ValueError("meter_t invalid")
        days_in = data.get("days")
        if days_in is None:
            days_in = {}
        if not isinstance(days_in, dict):
            raise TypeError("days")
        new_days: dict[str, dict[str, dict[str, Any]]] = {}
        entries = 0
        for day_iso, body in days_in.items():
            if entries >= MAX_BUCKET_ENTRIES:
                break
            if not isinstance(day_iso, str) or not isinstance(body, dict):
                continue
            buckets = body.get("buckets")
            if not isinstance(buckets, list):
                continue
            day_map: dict[str, dict[str, Any]] = {}
            for item in buckets:
                if entries >= MAX_BUCKET_ENTRIES:
                    break
                if not isinstance(item, dict):
                    continue
                start = item.get("start")
                if not isinstance(start, str):
                    continue
                # Accept digit strings (legacy); reject non-finite before int().
                wh_raw = item.get("wh")
                if isinstance(wh_raw, str):
                    try:
                        wh_raw = float(wh_raw.strip())
                    except ValueError:
                        continue
                wh_i = _as_nonneg_int(wh_raw)
                if wh_i is None:
                    continue
                day_map[start] = {
                    "wh": wh_i,
                    "partial": bool(item.get("partial", False)),
                }
                entries += 1
            if day_map:
                new_days[str(day_iso)] = day_map
        _days = new_days
        _meter_wh = mw
        _meter_t = mt
        _tz_name = tz_name
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        log.warning("state: energy_hours section dropped (%s)", type(exc).__name__)
        _days = {}
        _meter_wh = None
        _meter_t = None
        _tz_name = None


def _day_total_wh(day_iso: str) -> int:
    return sum(int(b["wh"]) for b in _days.get(day_iso, {}).values())


def snapshot_hours(current_raw_wh: float | None) -> dict[str, Any] | None:
    """Build GET /energy/hours body, or None if no baseline / bad tz."""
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
    day_start, _nxt, day_iso = local_day_bounds(tz, now)
    st = et.get_state()
    if st is None or st.day != day_iso or st.tz != tz_name:
        return None
    if current_raw_wh is None:
        return None

    y, m, d = (int(x) for x in day_iso.split("-"))
    noon = datetime(y, m, d, 12, 0, 0, tzinfo=tz)
    yday_iso = (noon - timedelta(days=1)).date().isoformat()
    cur_start = hour_start_for(now, tz)

    def build_day(d_iso: str, *, through_current: bool) -> dict[str, Any]:
        starts = list_hour_starts(d_iso, tz)
        stored = _days.get(d_iso, {})
        if through_current:
            if cur_start in starts:
                starts = starts[: starts.index(cur_start) + 1]
            else:
                # Still include the in-progress hour even if enum missed it.
                starts = list(starts)
                starts.append(cur_start)
        total_wh = 0
        buckets = []
        for s in starts:
            in_progress = bool(through_current and s == cur_start)
            b = stored.get(s)
            if b is None:
                wh_i = 0
                # Past empty hour → partial (gap/boot). Current hour empty →
                # in_progress only (not partial merely for rolling into the hour).
                partial = not in_progress
            else:
                wh_i = int(b["wh"])
                partial = bool(b["partial"])
            total_wh += wh_i
            buckets.append(
                {
                    "start": s,
                    "kwh": float(kwh_tenths(wh_i)),
                    "wh": wh_i,
                    "partial": partial,
                    "in_progress": in_progress,
                }
            )
        if through_current:
            day_partial = bool(st.partial)
            since = st.since
            d_start = iso_offset(day_start)
        else:
            day_partial = (
                bool(st.yesterday_partial)
                if st.yesterday_partial is not None
                else False
            )
            since = None
            yy, mm, dd = (int(x) for x in d_iso.split("-"))
            ys = datetime(yy, mm, dd, 0, 0, 0, tzinfo=tz)
            d_start = iso_offset(ys)
        return {
            "day": d_iso,
            "day_start": d_start,
            "total": float(kwh_tenths(total_wh)),
            "partial": day_partial,
            "since": since,
            "buckets": buckets,
        }

    today_body = build_day(day_iso, through_current=True)
    # total stays kwh_tenths(Σ wh) — do not overwrite with today_kwh (hides drift).
    snap = et.snapshot_today(current_raw_wh)
    if snap is not None:
        today_body["partial"] = bool(snap["partial"])
        today_body["since"] = snap.get("since")

    yesterday_body: dict[str, Any] | None = None
    if st.yesterday_start_wh is not None or yday_iso in _days:
        yesterday_body = build_day(yday_iso, through_current=False)
        if snap is not None and snap.get("yesterday_partial") is not None:
            yesterday_body["partial"] = bool(snap.get("yesterday_partial") or False)

    as_of = datetime.fromtimestamp(now, tz=timezone.utc).astimezone(tz)
    out: dict[str, Any] = {
        "tz": tz_name,
        "as_of": iso_offset(as_of),
        "today": today_body,
        "yesterday": yesterday_body,
    }
    return out
