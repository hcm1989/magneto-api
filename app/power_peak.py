"""v0.91 — today's peak power_w per local (Europe/Lisbon) calendar day.

Fed only from live (retain=0), parsed, finite power_w samples (same gate as the
v0.69 history, ``mqtt_cache.ingest_numeric_leaf``). Optional state.json key
``power_peak`` (schema_version stays 1). Day keyed by the local date string
(DST-safe); midnight reset is lazy (on sample and on read).
"""
from __future__ import annotations

import logging
import math
import re
from datetime import datetime, timezone
from typing import Any

from app.energy_today import (
    iso_offset,
    load_zone,
    local_day_bounds,
    magneto_tz_name,
    wall_time,
)

log = logging.getLogger("magneto_api.power_peak")

# Benje v0.91: readings above this are ignored for the peak only (junk / spikes).
PEAK_MAX_W = 10000.0
# Q1: a new peak asks for a state save at most once per this many seconds.
PEAK_SAVE_MIN_INTERVAL_S = 30.0
FUTURE_SLOP_S = 60.0
_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_state: dict[str, Any] | None = None  # {"day": str, "w": float, "t": float}
_tz_name: str | None = None
_skip_next = False  # Q2: first power_w after each link-up never counts
_save_pending = False
_last_save_mono: float | None = None


def _mono() -> float:
    # mqtt_cache._clock (monotonic; tests patch it). Lazy import: no cycle.
    from app import mqtt_cache as mc

    return float(mc._clock())


def reset_for_tests() -> None:
    global _state, _tz_name, _skip_next, _save_pending, _last_save_mono
    _state = None
    _tz_name = None
    _skip_next = False
    _save_pending = False
    _last_save_mono = None


def note_link_up() -> None:
    """Called from mqtt_cache._mark_link_up: skip the next live power_w (retained-as-live guard)."""
    global _skip_next
    _skip_next = True


def _day_of(tz, t: float) -> str:
    return local_day_bounds(tz, t)[2]


def _valid_w(w: object) -> float | None:
    if isinstance(w, bool) or not isinstance(w, (int, float)):
        return None
    w = float(w)
    if not math.isfinite(w) or w < 0 or w > PEAK_MAX_W:
        return None
    return w


def on_live_power(w: float, when: float | None = None) -> bool:
    """Feed one live sample. Returns True if the peak was raised (or a new day opened)."""
    global _state, _tz_name, _skip_next, _save_pending
    if _skip_next:
        _skip_next = False
        return False
    v = _valid_w(w)
    if v is None:
        return False
    tz = load_zone()
    if tz is None:
        return False
    t = wall_time() if when is None else float(when)
    day = _day_of(tz, t)
    if _state is None or _state["day"] != day or _tz_name != magneto_tz_name():
        _state = {"day": day, "w": v, "t": t}
        _tz_name = magneto_tz_name()
    elif v > _state["w"]:
        _state = {"day": day, "w": v, "t": t}
    else:
        return False
    _save_pending = True
    return True


def consume_save_request() -> bool:
    """True at most once per PEAK_SAVE_MIN_INTERVAL_S while a raised peak is unsaved."""
    global _save_pending, _last_save_mono
    if not _save_pending:
        return False
    now = _mono()
    if _last_save_mono is not None and now - _last_save_mono < PEAK_SAVE_MIN_INTERVAL_S:
        return False
    _save_pending = False
    _last_save_mono = now
    return True


def snapshot(now: float | None = None) -> dict[str, Any] | None:
    tz = load_zone()
    if tz is None or _state is None or _tz_name != magneto_tz_name():
        return None
    t_now = wall_time() if now is None else float(now)
    if _state["day"] != _day_of(tz, t_now):
        return None  # lazy midnight reset
    t = float(_state["t"])
    local = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(tz)
    return {
        "day": _state["day"],
        "tz": _tz_name,
        "peak_w": float(_state["w"]),
        "peak_t": t,
        "peak_at": iso_offset(local),
        "hhmm": local.strftime("%H:%M"),
    }


def export_for_persist() -> dict[str, Any] | None:
    if _state is None:
        return None
    return {
        "tz": _tz_name or magneto_tz_name(),
        "day": _state["day"],
        "w": float(_state["w"]),
        "t": float(_state["t"]),
    }


def import_from_persist(data: object) -> None:
    """Restore today's peak only (same tz, t inside its day, finite w). Max-merge. Never raises."""
    global _state, _tz_name
    try:
        if not isinstance(data, dict):
            raise TypeError("section")
        tz_name = data.get("tz")
        day = data.get("day")
        w = _valid_w(data.get("w"))
        t_raw = data.get("t")
        if not isinstance(tz_name, str) or tz_name != magneto_tz_name():
            raise ValueError("tz")
        if not isinstance(day, str) or not _DAY_RE.match(day):
            raise ValueError("day")
        if w is None:
            raise ValueError("w")
        if isinstance(t_raw, bool) or not isinstance(t_raw, (int, float)) or not math.isfinite(t_raw):
            raise ValueError("t")
        t = float(t_raw)
        tz = load_zone()
        if tz is None:
            raise ValueError("zone")
        now = wall_time()
        if t > now + FUTURE_SLOP_S:
            raise ValueError("future")
        if _day_of(tz, t) != day or day != _day_of(tz, now):
            raise ValueError("not today")
    except (TypeError, ValueError, OverflowError) as exc:
        log.info("state: power_peak section dropped (%s)", exc)
        return
    if (
        _state is not None
        and _tz_name == tz_name
        and _state["day"] == day
        and (_state["w"] > w or (_state["w"] == w and _state["t"] <= t))
    ):
        return  # in-memory peak already higher (or same value earlier): keep it
    _state = {"day": day, "w": w, "t": t}
    _tz_name = tz_name
