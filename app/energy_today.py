"""v0.73 — energy today from Mystique energy_wh (read-only, no new MQTT topics).

Whole-kWh display; quantize to nearest 1000 Wh before math (float exact to 2^24 Wh).
Day baselines in optional state.json key energy_day (schema_version stays 1).
"""
from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

log = logging.getLogger("magneto_api.energy_today")

CARRY_OVER_S = 15 * 60.0  # use pre-midnight live as baseline if within this
MIN_PLAUSIBILITY_WINDOW_S = 15 * 60.0  # never sample-to-sample for jump check
DEFAULT_TZ = "Europe/Lisbon"
DEFAULT_MAX_KW = 5.0

# Injectable wall clock (tests).
_wall_time: Callable[[], float] = time.time


def wall_time() -> float:
    return float(_wall_time())


def set_wall_time_for_tests(fn: Callable[[], float] | None) -> None:
    """pytest: pass a callable, or None to restore time.time."""
    global _wall_time
    _wall_time = time.time if fn is None else fn


def magneto_tz_name() -> str:
    raw = os.environ.get("MAGNETO_TZ", "").strip()
    return raw or DEFAULT_TZ


def energy_max_kw() -> float:
    raw = os.environ.get("MAGNETO_ENERGY_MAX_KW", "").strip()
    if not raw:
        return DEFAULT_MAX_KW
    try:
        v = float(raw)
    except ValueError:
        return DEFAULT_MAX_KW
    if v != v or v <= 0 or v == float("inf"):
        return DEFAULT_MAX_KW
    return v


def quantize_wh(raw_wh: float) -> int:
    """Nearest 1000 Wh (Ea+ 1 kWh steps; float safe only to 2^24 Wh)."""
    return int(round(raw_wh / 1000.0) * 1000)


def load_zone(name: str | None = None) -> ZoneInfo:
    """Raise ZoneInfoNotFoundError if unavailable."""
    return ZoneInfo(name or magneto_tz_name())


def local_day_bounds(tz: ZoneInfo, when: float | None = None) -> tuple[datetime, datetime, str]:
    """Return (day_start, next_midnight, day_iso) in tz for wall epoch `when`."""
    t = wall_time() if when is None else when
    local = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(tz)
    start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    nxt = start + timedelta(days=1)  # zoneinfo handles DST length
    return start, nxt, start.date().isoformat()


def iso_offset(dt: datetime) -> str:
    """ISO 8601 with explicit UTC offset (no Z)."""
    if dt.tzinfo is None:
        raise ValueError("dt must be aware")
    return dt.isoformat(timespec="seconds")


@dataclass
class EnergyDayState:
    tz: str
    day: str  # YYYY-MM-DD local
    start_wh: int
    start_t: float
    partial: bool
    since: str | None  # HH:MM local when partial
    yesterday_start_wh: int | None = None
    yesterday_partial: bool | None = None
    last_live_wh: int | None = None
    last_live_t: float | None = None
    last_distinct_wh: int | None = None
    last_distinct_t: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "tz": self.tz,
            "day": self.day,
            "start_wh": self.start_wh,
            "start_t": self.start_t,
            "partial": self.partial,
            "since": self.since,
            "yesterday_start_wh": self.yesterday_start_wh,
            "yesterday_partial": self.yesterday_partial,
            "last_live_wh": self.last_live_wh,
            "last_live_t": self.last_live_t,
            "last_distinct_wh": self.last_distinct_wh,
            "last_distinct_t": self.last_distinct_t,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> EnergyDayState | None:
        try:
            tz = d["tz"]
            day = d["day"]
            start_wh = int(d["start_wh"])
            start_t = float(d["start_t"])
            partial = bool(d["partial"])
            since = d.get("since")
            if since is not None:
                since = str(since)
            ysw = d.get("yesterday_start_wh")
            ysw_i = int(ysw) if ysw is not None else None
            yp = d.get("yesterday_partial")
            yp_b = bool(yp) if yp is not None else None
            llw = d.get("last_live_wh")
            llt = d.get("last_live_t")
            ldw = d.get("last_distinct_wh")
            ldt = d.get("last_distinct_t")
            return cls(
                tz=str(tz),
                day=str(day),
                start_wh=start_wh,
                start_t=start_t,
                partial=partial,
                since=since,
                yesterday_start_wh=ysw_i,
                yesterday_partial=yp_b,
                last_live_wh=int(llw) if llw is not None else None,
                last_live_t=float(llt) if llt is not None else None,
                last_distinct_wh=int(ldw) if ldw is not None else None,
                last_distinct_t=float(ldt) if ldt is not None else None,
            )
        except (KeyError, TypeError, ValueError):
            return None


_state: EnergyDayState | None = None


def get_state() -> EnergyDayState | None:
    return _state


def reset_for_tests() -> None:
    """Clear day state only; wall clock is owned by the test."""
    global _state
    _state = None


def export_for_persist() -> dict[str, Any] | None:
    return None if _state is None else _state.to_dict()


def import_from_persist(data: object) -> None:
    """Restore optional energy_day; ignore bad shapes."""
    global _state
    if not isinstance(data, dict):
        return
    st = EnergyDayState.from_dict(data)
    if st is None:
        log.warning("state: energy_day section dropped (bad shape)")
        return
    _state = st


def _hhmm_local(tz: ZoneInfo, when: float) -> str:
    local = datetime.fromtimestamp(when, tz=timezone.utc).astimezone(tz)
    return local.strftime("%H:%M")


def _plausible(delta_wh: int, elapsed_s: float, max_kw: float) -> bool:
    """True if delta_wh could occur in elapsed_s at max_kw (min window applied)."""
    if delta_wh < 0:
        return False
    window_s = max(elapsed_s, MIN_PLAUSIBILITY_WINDOW_S)
    allowed = max_kw * 1000.0 * (window_s / 3600.0)
    return float(delta_wh) <= allowed + 1e-6


def on_live_energy(raw_wh: float, when: float | None = None) -> None:
    """Update day baseline from a LIVE (retain=0) energy_wh reading."""
    global _state
    t = wall_time() if when is None else when
    q = quantize_wh(raw_wh)
    max_kw = energy_max_kw()
    try:
        tz = load_zone()
    except ZoneInfoNotFoundError:
        log.error("energy today: timezone %r unavailable", magneto_tz_name())
        return
    tz_name = magneto_tz_name()
    day_start, _nxt, day_iso = local_day_bounds(tz, t)
    day_start_epoch = day_start.timestamp()

    st = _state
    # Rollover to a new civil day
    if st is None or st.day != day_iso or st.tz != tz_name:
        yesterday_start = st.start_wh if st is not None else None
        yesterday_partial = st.partial if st is not None else None
        # Carry-over: last live within 15 min before this midnight
        use_carry = False
        start_wh = q
        start_t = t
        partial = True
        since = _hhmm_local(tz, t)
        if st is not None and st.last_live_wh is not None and st.last_live_t is not None:
            if day_start_epoch - CARRY_OVER_S <= st.last_live_t < day_start_epoch:
                start_wh = st.last_live_wh
                start_t = st.last_live_t
                partial = False
                since = None
                use_carry = True
        if not use_carry and st is not None and st.last_live_t is not None:
            # first live of day arriving now — partial unless somehow at midnight
            if t < day_start_epoch + 1.0:
                partial = False
                since = None
                start_wh = q
                start_t = t
        _state = EnergyDayState(
            tz=tz_name,
            day=day_iso,
            start_wh=start_wh,
            start_t=start_t,
            partial=partial,
            since=since,
            yesterday_start_wh=yesterday_start,
            yesterday_partial=yesterday_partial,
            last_live_wh=q,
            last_live_t=t,
            last_distinct_wh=q,
            last_distinct_t=t,
        )
        return

    # Same day — reset / implausible jump (from baseline OR last distinct + min window)
    assert st is not None

    def _rebaseline(reason: str) -> None:
        log.warning(
            "energy today: re-baseline (%s) day=%s start_wh=%s reading_wh=%s",
            reason,
            st.day,
            st.start_wh,
            q,
        )
        st.start_wh = q
        st.start_t = t
        st.partial = True
        st.since = _hhmm_local(tz, t)
        st.last_distinct_wh = q
        st.last_distinct_t = t
        st.last_live_wh = q
        st.last_live_t = t

    if q < st.start_wh:
        _rebaseline("reset")
        return
    if st.last_distinct_wh is not None and q < st.last_distinct_wh:
        _rebaseline("reset")
        return

    if not _plausible(q - st.start_wh, t - st.start_t, max_kw):
        _rebaseline("implausible from baseline")
        return

    if (
        st.last_distinct_wh is not None
        and st.last_distinct_t is not None
        and q != st.last_distinct_wh
        and not _plausible(q - st.last_distinct_wh, t - st.last_distinct_t, max_kw)
    ):
        _rebaseline("implausible distinct jump")
        return

    if st.last_distinct_wh is None or q != st.last_distinct_wh:
        st.last_distinct_wh = q
        st.last_distinct_t = t
    st.last_live_wh = q
    st.last_live_t = t



def snapshot_today(current_raw_wh: float | None) -> dict[str, Any] | None:
    """Build route body, or None if no baseline yet.

    Raises ZoneInfoNotFoundError if tz missing.
    """
    tz = load_zone()
    tz_name = magneto_tz_name()
    now = wall_time()
    day_start, _nxt, day_iso = local_day_bounds(tz, now)
    st = _state
    if st is None or st.day != day_iso or st.tz != tz_name:
        return None
    if current_raw_wh is None:
        return None
    q = quantize_wh(current_raw_wh)
    today_kwh = max(0, (q - st.start_wh) // 1000)
    yesterday_kwh: int | None = None
    yesterday_partial: bool | None = None
    if st.yesterday_start_wh is not None:
        yesterday_kwh = max(0, (st.start_wh - st.yesterday_start_wh) // 1000)
        yesterday_partial = bool(st.yesterday_partial) if st.yesterday_partial is not None else False
    as_of = datetime.fromtimestamp(now, tz=timezone.utc).astimezone(tz)
    return {
        "tz": tz_name,
        "day_start": iso_offset(day_start),
        "today_kwh": int(today_kwh),
        "partial": bool(st.partial),
        "since": st.since,
        "yesterday_kwh": yesterday_kwh,
        "yesterday_partial": yesterday_partial,
        "as_of": iso_offset(as_of),
    }
