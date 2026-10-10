"""v0.75 — daily Lisbon-midnight energy_wh snapshots for bill-check.

Optional state.json key energy_snapshots; schema_version stays 1.
Reuse energy_today helpers (quantize, TZ, CARRY_OVER_S). Never raises into MQTT.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

from app.energy_today import (
    CARRY_OVER_S,
    OLD_GRID_WH,
    _finite_wh,
    iso_offset,
    load_zone,
    local_day_bounds,
    magneto_tz_name,
    quantize_wh,
    wall_time,
)

log = logging.getLogger("magneto_api.energy_snapshots")

RETENTION_DAYS = 400
COUNT_CAP = RETENTION_DAYS + 31  # hard bound; futures count
# Accept a new snap date D if empty or D <= newest_nonfuture + this many days.
# Larger gaps are skipped until 3 consecutive advancing local dates are skipped
# (NTP/outage recovery). Forward jumps of 2..62 days can still create a snap for
# that date which is never overwritten when the date arrives for real — documented.
MAX_FORWARD_GAP_DAYS = 62
SKIP_STREAK_ACCEPT = 3
_HOOK_WARN_INTERVAL_S = 60.0

_snapshots: dict[str, "Snap"] = {}
_last_live_wh: int | None = None
_last_live_t: float | None = None
_hook_warned_mono: float | None = None
_skip_warned_mono: float | None = None
_persist_requested: bool = False
# Consecutive advancing skipped dates (ISO) for outage/NTP recovery.
_skip_streak: list[str] = []


@dataclass(frozen=True)
class Snap:
    wh: int
    t: float  # wall epoch of the reading used
    late: bool

    def to_dict(self, tz_name: str | None = None) -> dict[str, Any]:
        from zoneinfo import ZoneInfo

        tz = load_zone(tz_name) if tz_name else load_zone()
        if tz is None:
            # Fallback ISO in UTC if zone broken (should be rare after live path)
            dt = datetime.fromtimestamp(self.t, tz=timezone.utc)
            t_iso = iso_offset(dt)
        else:
            dt = datetime.fromtimestamp(self.t, tz=timezone.utc).astimezone(tz)
            t_iso = iso_offset(dt)
        return {"wh": int(self.wh), "t": t_iso, "late": bool(self.late)}


def reset_for_tests() -> None:
    global _snapshots, _last_live_wh, _last_live_t, _hook_warned_mono
    global _skip_warned_mono, _persist_requested, _skip_streak
    _snapshots = {}
    _last_live_wh = None
    _last_live_t = None
    _hook_warned_mono = None
    _skip_warned_mono = None
    _persist_requested = False
    _skip_streak = []


def get_snapshots() -> dict[str, Snap]:
    return dict(_snapshots)


def get_snap(day_iso: str) -> Snap | None:
    today = _today_iso()
    if today is not None and day_iso > today:
        return None
    return _snapshots.get(day_iso)


def consume_persist_request() -> bool:
    """True if a new snapshot was recorded since last consume (prompt save)."""
    global _persist_requested
    if not _persist_requested:
        return False
    _persist_requested = False
    return True


def export_for_persist() -> dict[str, Any] | None:
    _trim()
    if not _snapshots:
        return None
    tz_name = magneto_tz_name()
    out: dict[str, Any] = {}
    for day in sorted(_snapshots.keys()):
        out[day] = _snapshots[day].to_dict(tz_name)
    return out


def import_from_persist(data: object) -> None:
    """Load energy_snapshots; drop corrupt key/entries with one warning each shape."""
    global _snapshots
    if data is None:
        return
    if not isinstance(data, dict):
        log.warning("state: energy_snapshots section dropped (bad shape)")
        return
    loaded: dict[str, Snap] = {}
    dropped_entry = False
    for key, val in data.items():
        if not isinstance(key, str) or len(key) != 10 or key[4] != "-" or key[7] != "-":
            dropped_entry = True
            continue
        try:
            datetime.strptime(key, "%Y-%m-%d")
        except ValueError:
            dropped_entry = True
            continue
        if not isinstance(val, dict):
            dropped_entry = True
            continue
        wh = val.get("wh")
        t_raw = val.get("t")
        late = val.get("late")
        if not isinstance(wh, int) or isinstance(wh, bool) or wh < 0:
            # JSON may load large ints; also accept float that is whole
            if isinstance(wh, float) and wh.is_integer() and wh >= 0:
                wh = int(wh)
            else:
                dropped_entry = True
                continue
        if not isinstance(late, bool):
            dropped_entry = True
            continue
        t_epoch = _parse_t(t_raw)
        if t_epoch is None:
            dropped_entry = True
            continue
        loaded[key] = Snap(wh=int(wh), t=t_epoch, late=bool(late))
    if dropped_entry:
        log.warning("state: energy_snapshots dropped one or more bad entries")
    # Keep future-dated entries in storage (clock may be behind); get_snap hides them.
    _snapshots = loaded
    _trim()


def _parse_t(t_raw: object) -> float | None:
    if isinstance(t_raw, (int, float)) and not isinstance(t_raw, bool):
        import math

        if math.isfinite(float(t_raw)):
            return float(t_raw)
        return None
    if not isinstance(t_raw, str) or not t_raw:
        return None
    try:
        # Support ISO with offset
        s = t_raw.replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            return None
        return dt.timestamp()
    except ValueError:
        return None


def _today_iso() -> str | None:
    tz = load_zone()
    if tz is None:
        return None
    _s, _n, day_iso = local_day_bounds(tz)
    return day_iso


def _newest_nonfuture(today: str | None) -> str | None:
    """Newest stored date that is not after the current local date."""
    if not _snapshots:
        return None
    if today is None:
        return max(_snapshots.keys())
    nf = [k for k in _snapshots if k <= today]
    return max(nf) if nf else None


def _trim() -> None:
    """Prune by age vs *current local date* when clock is sane; hard count cap.

    Age-prune only when today >= newest non-future stored date (so a clock
    that is behind never deletes). Future-dated keys are kept but ignored on
    read. Count cap COUNT_CAP: drop furthest-future first, then oldest.
    Never prune relative to a future/implausible newest date.
    """
    global _snapshots
    if not _snapshots:
        return
    today = _today_iso()
    newest_nf = _newest_nonfuture(today)
    # Age-prune only when wall date is sane vs newest non-future (not years ahead).
    if (
        today is not None
        and newest_nf is not None
        and today >= newest_nf
        and (date.fromisoformat(today) - date.fromisoformat(newest_nf)).days
        <= MAX_FORWARD_GAP_DAYS
    ):
        cutoff = (
            date.fromisoformat(today) - timedelta(days=RETENTION_DAYS)
        ).isoformat()
        _snapshots = {k: v for k, v in _snapshots.items() if k >= cutoff or k > today}
    # Hard count cap: drop furthest-future first, then oldest
    while len(_snapshots) > COUNT_CAP:
        today2 = today or max(_snapshots.keys())
        futures = sorted(k for k in _snapshots if k > today2)
        if futures:
            del _snapshots[futures[-1]]  # furthest future
            continue
        oldest = min(_snapshots.keys())
        del _snapshots[oldest]


def _warn_skip_once(msg: str, *args: object) -> None:
    global _skip_warned_mono
    import time

    now = time.monotonic()
    if _skip_warned_mono is not None and now - _skip_warned_mono < _HOOK_WARN_INTERVAL_S:
        return
    _skip_warned_mono = now
    log.warning(msg, *args)


def _may_create_snapshot(day_iso: str, today: str | None) -> bool:
    """True if date D may be stored under the forward-clock / outage rule.

    Accept D when there are no stored snaps, or D ≤ newest_nonfuture + 62 days.
    Otherwise skip (log once) and record the date. After 3 distinct consecutive
    advancing skipped local dates, accept from then on (clock really moved /
    long outage recovery).
    """
    global _skip_streak
    newest_nf = _newest_nonfuture(today)
    if newest_nf is None:
        _skip_streak = []
        return True
    newest_d = date.fromisoformat(newest_nf)
    d = date.fromisoformat(day_iso)
    gap = (d - newest_d).days
    if gap <= MAX_FORWARD_GAP_DAYS:
        _skip_streak = []
        return True
    # Implausibly ahead — track consecutive advancing skip streak
    if not _skip_streak or day_iso > _skip_streak[-1]:
        if _skip_streak:
            prev = date.fromisoformat(_skip_streak[-1])
            if (d - prev).days == 1:
                _skip_streak.append(day_iso)
            else:
                _skip_streak = [day_iso]
        else:
            _skip_streak = [day_iso]
    elif day_iso != _skip_streak[-1]:
        # non-advancing / earlier — reset
        _skip_streak = [day_iso]
    # same day re-skip: leave streak
    if len(_skip_streak) >= SKIP_STREAK_ACCEPT:
        _warn_skip_once(
            "energy snapshots: accepting after %s consecutive skipped dates (now %s)",
            SKIP_STREAK_ACCEPT,
            day_iso,
        )
        _skip_streak = []
        return True
    _warn_skip_once(
        "energy snapshots: skip implausible date %s (newest_nonfuture=%s gap=%s)",
        day_iso,
        newest_nf,
        gap,
    )
    return False


def on_live_energy(raw_wh: float, when: float | None = None) -> bool:
    """Record midnight snapshot when first LIVE of a local day arrives. Never raises.

    Returns True if a new snapshot was written (caller should persist promptly).
    """
    try:
        return _on_live_energy_inner(raw_wh, when)
    except Exception as exc:  # noqa: BLE001
        _warn_hook_once(exc)
        return False


def _warn_hook_once(exc: BaseException) -> None:
    global _hook_warned_mono
    import time

    now = time.monotonic()
    if _hook_warned_mono is not None and now - _hook_warned_mono < _HOOK_WARN_INTERVAL_S:
        return
    _hook_warned_mono = now
    log.warning(
        "energy snapshots: live hook failed (%s: %s)", type(exc).__name__, exc
    )


def _on_live_energy_inner(raw_wh: float, when: float | None) -> bool:
    global _snapshots, _last_live_wh, _last_live_t, _persist_requested
    if not _finite_wh(raw_wh):
        return False
    t = wall_time() if when is None else float(when)
    q = quantize_wh(float(raw_wh))
    # Coarse fallback after a finer last: on-grid floor must not lower last_live
    # (would poison midnight carry / bill snaps). Heartbeat only.
    if (
        _last_live_wh is not None
        and int(q) % OLD_GRID_WH == 0
        and int(q) == (int(_last_live_wh) // OLD_GRID_WH) * OLD_GRID_WH
        and int(q) < int(_last_live_wh)
    ):
        _last_live_t = t
        return False

    tz = load_zone()
    if tz is None:
        # Still track last live for future once TZ recovers? Skip — no date.
        _last_live_wh = q
        _last_live_t = t
        return False

    day_start, _nxt, day_iso = local_day_bounds(tz, t)
    m_epoch = day_start.timestamp()

    created = False
    today_iso = day_iso  # local date of this reading
    if day_iso not in _snapshots:
        if not _may_create_snapshot(day_iso, today_iso):
            # Still track last live for carry-over; do not store snap
            _last_live_wh = q
            _last_live_t = t
            return False
        # Rule for date D when first accepted live on D arrives at t.
        # Never carry a pre-midnight value across a confirmed decrease/reset.
        if t - m_epoch <= CARRY_OVER_S:
            snap = Snap(wh=q, t=t, late=False)
        elif (
            _last_live_t is not None
            and _last_live_wh is not None
            and q >= _last_live_wh
            and m_epoch - CARRY_OVER_S <= _last_live_t < m_epoch
        ):
            snap = Snap(wh=_last_live_wh, t=_last_live_t, late=False)
        else:
            snap = Snap(wh=q, t=t, late=True)
        _snapshots[day_iso] = snap
        _trim()
        _persist_requested = True
        created = True

    _last_live_wh = q
    _last_live_t = t
    return created


def seed_last_live_for_tests(wh: int, t: float) -> None:
    """pytest: set last-live without creating a snapshot."""
    global _last_live_wh, _last_live_t
    _last_live_wh = int(wh)
    _last_live_t = float(t)


def put_snap_for_tests(day_iso: str, wh: int, t: float, late: bool) -> None:
    global _snapshots, _persist_requested
    _snapshots[day_iso] = Snap(wh=int(wh), t=float(t), late=bool(late))
    _trim()
    _persist_requested = True
