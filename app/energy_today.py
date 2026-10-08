"""v0.73 — energy today from Mystique energy_wh (read-only, no new MQTT topics).

Whole-kWh display; quantize to nearest 1000 Wh before math (float exact to 2^24 Wh).
Day baselines in optional state.json key energy_day (schema_version stays 1).
"""
from __future__ import annotations

import logging
import math
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from zoneinfo import ZoneInfo

log = logging.getLogger("magneto_api.energy_today")

CARRY_OVER_S = 15 * 60.0
MIN_PLAUSIBILITY_WINDOW_S = 15 * 60.0
QUANTUM_WH = 1000  # one Ea+ step; added on top of MAX_KW×window everywhere
DEFAULT_TZ = "Europe/Lisbon"
DEFAULT_MAX_KW = 5.0
_TZ_WARN_INTERVAL_S = 60.0
_HOOK_WARN_INTERVAL_S = 60.0

_wall_time: Callable[[], float] = time.time
_tz_warned_mono: float | None = None
_hook_warned_mono: float | None = None


def wall_time() -> float:
    return float(_wall_time())


def set_wall_time_for_tests(fn: Callable[[], float] | None) -> None:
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
    if not math.isfinite(v) or v <= 0:
        return DEFAULT_MAX_KW
    return v


def quantize_wh(raw_wh: float) -> int:
    """Nearest 1000 Wh (Ea+ 1 kWh steps; float safe only to 2^24 Wh)."""
    return int(round(raw_wh / float(QUANTUM_WH)) * QUANTUM_WH)


def _warn_tz_once(exc: BaseException) -> None:
    global _tz_warned_mono
    now = time.monotonic()
    if _tz_warned_mono is not None and now - _tz_warned_mono < _TZ_WARN_INTERVAL_S:
        return
    _tz_warned_mono = now
    log.error(
        "energy today: timezone %r unavailable (%s: %s)",
        magneto_tz_name(),
        type(exc).__name__,
        exc,
    )


def load_zone(name: str | None = None) -> ZoneInfo | None:
    """Return ZoneInfo or None (logs once on failure; never raises)."""
    try:
        return ZoneInfo(name or magneto_tz_name())
    except Exception as exc:  # noqa: BLE001 — ZoneInfoNotFoundError, ValueError, OSError, …
        _warn_tz_once(exc)
        return None


def local_day_bounds(
    tz: ZoneInfo, when: float | None = None
) -> tuple[datetime, datetime, str]:
    t = wall_time() if when is None else when
    local = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(tz)
    start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    nxt = start + timedelta(days=1)
    return start, nxt, start.date().isoformat()


def iso_offset(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("dt must be aware")
    return dt.isoformat(timespec="seconds")


def _prev_local_day_iso(day_iso: str, tz: ZoneInfo) -> str:
    """Calendar previous local day (DST-safe)."""
    y, m, d = (int(x) for x in day_iso.split("-"))
    noon = datetime(y, m, d, 12, 0, 0, tzinfo=tz)
    prev = (noon - timedelta(days=1)).date().isoformat()
    return prev


@dataclass
class EnergyDayState:
    tz: str
    day: str
    start_wh: int
    start_t: float
    partial: bool
    since: str | None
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
            since = d.get("since")
            if since is not None:
                since = str(since)
            ysw = d.get("yesterday_start_wh")
            yp = d.get("yesterday_partial")
            llw, llt = d.get("last_live_wh"), d.get("last_live_t")
            ldw, ldt = d.get("last_distinct_wh"), d.get("last_distinct_t")
            return cls(
                tz=str(d["tz"]),
                day=str(d["day"]),
                start_wh=int(d["start_wh"]),
                start_t=float(d["start_t"]),
                partial=bool(d["partial"]),
                since=since,
                yesterday_start_wh=int(ysw) if ysw is not None else None,
                yesterday_partial=bool(yp) if yp is not None else None,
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
    global _state, _tz_warned_mono, _hook_warned_mono
    _state = None
    _tz_warned_mono = None
    _hook_warned_mono = None


def export_for_persist() -> dict[str, Any] | None:
    return None if _state is None else _state.to_dict()


def import_from_persist(data: object) -> None:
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
    """True if delta_wh could occur given max_kw, min window, and ±1 kWh quantum."""
    if delta_wh < 0:
        return False
    window_s = max(elapsed_s, MIN_PLAUSIBILITY_WINDOW_S)
    allowed = max_kw * 1000.0 * (window_s / 3600.0) + float(QUANTUM_WH)
    return float(delta_wh) <= allowed + 1e-6


def _finite_wh(raw_wh: float) -> bool:
    return isinstance(raw_wh, (int, float)) and math.isfinite(float(raw_wh))


def on_live_energy(raw_wh: float, when: float | None = None) -> bool:
    """Update day baseline from a LIVE energy_wh. Never raises.

    Returns True if the reading is accepted for downstream consumers (v0.75
    snapshots). False for non-finite / bad tz / day-open implausible upward
    jump vs prior last_live / same-day implausible re-baseline. Decreases
    still re-baseline (accepted) — energy_today does not reject resets.
    """
    try:
        return _on_live_energy_inner(raw_wh, when)
    except Exception as exc:  # noqa: BLE001
        _warn_hook_once(exc)
        return False


def _warn_hook_once(exc: BaseException) -> None:
    global _hook_warned_mono
    now = time.monotonic()
    if _hook_warned_mono is not None and now - _hook_warned_mono < _HOOK_WARN_INTERVAL_S:
        return
    _hook_warned_mono = now
    log.warning(
        "energy today: live hook failed (%s: %s)", type(exc).__name__, exc
    )


def _on_live_energy_inner(raw_wh: float, when: float | None) -> bool:
    """Return True if the reading is accepted for snapshots / last_live chain."""
    global _state
    if not _finite_wh(raw_wh):
        log.warning("energy today: ignore non-finite energy_wh %r", raw_wh)
        return False
    t = wall_time() if when is None else when
    q = quantize_wh(float(raw_wh))
    max_kw = energy_max_kw()
    tz = load_zone()
    if tz is None:
        return False
    tz_name = magneto_tz_name()
    day_start, _nxt, day_iso = local_day_bounds(tz, t)
    day_start_epoch = day_start.timestamp()

    st = _state
    if st is None or st.day != day_iso or st.tz != tz_name:
        # Reject day-open upward glitch vs prior last_live (same MAGNETO_ENERGY_MAX_KW
        # gate as same-day path). Do not update state — next plausible reading opens.
        # Decreases are allowed (meter reset/swap); energy_today never rejects them.
        if (
            st is not None
            and st.last_live_wh is not None
            and st.last_live_t is not None
            and q > st.last_live_wh
            and not _plausible(q - st.last_live_wh, t - st.last_live_t, max_kw)
        ):
            log.warning(
                "energy today: ignore day-open implausible jump day=%s "
                "prior_wh=%s reading_wh=%s",
                day_iso,
                st.last_live_wh,
                q,
            )
            return False

        # Yesterday only if stored day is exactly the previous local calendar day
        yesterday_start: int | None = None
        yesterday_partial: bool | None = None
        if st is not None and st.tz == tz_name:
            if st.day == _prev_local_day_iso(day_iso, tz):
                yesterday_start = st.start_wh
                # If we cannot carry midnight tightly, yesterday's close is incomplete
                yesterday_partial = bool(st.partial)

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

        if yesterday_start is not None:
            # Overnight gap / late first live → yesterday_partial must be true
            if not use_carry:
                yesterday_partial = True
            elif yesterday_partial is None:
                yesterday_partial = False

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
        return True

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
        return True  # decreases accepted (re-baseline); not rejected
    if st.last_distinct_wh is not None and q < st.last_distinct_wh:
        _rebaseline("reset")
        return True

    if not _plausible(q - st.start_wh, t - st.start_t, max_kw):
        _rebaseline("implausible from baseline")
        return False  # applied to energy_today state, not for snapshots

    if (
        st.last_distinct_wh is not None
        and st.last_distinct_t is not None
        and q != st.last_distinct_wh
        and not _plausible(q - st.last_distinct_wh, t - st.last_distinct_t, max_kw)
    ):
        _rebaseline("implausible distinct jump")
        return False

    if st.last_distinct_wh is None or q != st.last_distinct_wh:
        st.last_distinct_wh = q
        st.last_distinct_t = t
    st.last_live_wh = q
    st.last_live_t = t
    return True


def snapshot_today(current_raw_wh: float | None) -> dict[str, Any] | None:
    """Build route body, or None if no baseline / bad tz / non-finite.

    Never raises (tz failures return None after one log).
    """
    if current_raw_wh is not None and not _finite_wh(current_raw_wh):
        return None
    tz = load_zone()
    if tz is None:
        return None
    tz_name = magneto_tz_name()
    now = wall_time()
    day_start, _nxt, day_iso = local_day_bounds(tz, now)
    st = _state
    if st is None or st.day != day_iso or st.tz != tz_name:
        return None
    if current_raw_wh is None:
        return None
    q = quantize_wh(float(current_raw_wh))
    today_kwh = max(0, (q - st.start_wh) // QUANTUM_WH)
    yesterday_kwh: int | None = None
    yesterday_partial: bool | None = None
    if st.yesterday_start_wh is not None:
        yesterday_kwh = max(0, (st.start_wh - st.yesterday_start_wh) // QUANTUM_WH)
        yesterday_partial = (
            bool(st.yesterday_partial) if st.yesterday_partial is not None else False
        )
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
