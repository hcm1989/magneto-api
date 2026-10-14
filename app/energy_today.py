"""v0.73/v0.79/v0.80 — energy today from Mystique energy_wh (read-only, no new MQTT topics).

v0.79: QUANTUM_WH=1 (wire round); SLACK_WH=1000 (jump gate); today/yesterday 0.1 kWh; rEa+ absorb.
v0.80: accepted-live hourly buckets via energy_hours (sibling state key; schema_version 1).
v0.85: sealed multi-day ring via energy_days (sibling state key; schema_version 1).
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
QUANTUM_WH = 1  # v0.79 whole-Wh wire rounding
SLACK_WH = 1000  # jump-gate slack: coarse 1000 Wh ticks still arrive pre-flash / fallback
OLD_GRID_WH = 1000  # pre-rEa+ publish grid (detect first off-grid live)
TRANSITION_GAP_S = 5 * 60.0  # absorb only if gap since last accepted ≤ this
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
    """Nearest QUANTUM_WH (v0.79: 1 Wh)."""
    return int(round(raw_wh / float(QUANTUM_WH)) * QUANTUM_WH)


def kwh_tenths(delta_wh: int) -> float:
    """Non-negative Wh delta → kWh at 0.1 with ROUND_HALF_UP (same as bill_check).

    Python ``round`` on floats is half-even *and* float-noisy (150 Wh → 0.1).
    Use Decimal half-up so today/yesterday match bill our_kwh tenths.
    """
    from decimal import Decimal, ROUND_HALF_UP

    d = (Decimal(max(0, int(delta_wh))) / Decimal(1000)).quantize(
        Decimal("0.1"), rounding=ROUND_HALF_UP
    )
    return float(d)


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
        out: dict[str, Any] = {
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
        if _fine_seen:
            out["fine_seen"] = True
        return out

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
            global _fine_seen
            if d.get("fine_seen") is True:
                _fine_seen = True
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
_fine_seen: bool = False  # sticky rEa+ transition; persisted as energy_day.fine_seen
_transition_logged: bool = False
# Confirm-before-accept (v0.75): one pending candidate; last_live unchanged until OK.
_pending_base_wh: int | None = None  # first candidate value (re-baseline target)
_pending_wh: int | None = None  # latest candidate value (consistency check)
_pending_first_t: float | None = None
_pending_last_t: float | None = None
_pending_count: int = 0
_reject_warned_mono: float | None = None
CONFIRM_MIN_COUNT = 3
CONFIRM_MIN_SPAN_S = 600.0  # 10 minutes

# v0.82 ingest health (memory-only; fine_seen stays the only persisted flag)
_last_absorb: dict[str, object] | None = None  # {t, step_wh, gap_s, absorbed}
_coarse_hold_messages: int = 0
_coarse_hold_episodes: int = 0
_coarse_hold_last_t: float | None = None
_last_accept_was_coarse_hold: bool = False
_rebaseline_count: int = 0
_last_rebaseline: dict[str, object] | None = None  # {t, reason, delta_wh, from_wh, to_wh}


def get_state() -> EnergyDayState | None:
    return _state


def reset_for_tests() -> None:
    global _state, _tz_warned_mono, _hook_warned_mono
    global _pending_base_wh, _pending_wh, _pending_first_t, _pending_last_t
    global _pending_count, _reject_warned_mono
    global _fine_seen, _transition_logged
    global _last_absorb, _coarse_hold_messages, _coarse_hold_episodes, _coarse_hold_last_t
    global _last_accept_was_coarse_hold
    global _rebaseline_count, _last_rebaseline
    _state = None
    _fine_seen = False
    _transition_logged = False
    _tz_warned_mono = None
    _hook_warned_mono = None
    _pending_base_wh = None
    _pending_wh = None
    _pending_first_t = None
    _pending_last_t = None
    _pending_count = 0
    _reject_warned_mono = None
    _last_absorb = None
    _coarse_hold_messages = 0
    _coarse_hold_episodes = 0
    _coarse_hold_last_t = None
    _last_accept_was_coarse_hold = False
    _rebaseline_count = 0
    _last_rebaseline = None
    try:
        from app import energy_hours as eh

        eh.reset_for_tests()
    except Exception:  # noqa: BLE001
        pass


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
    """True if delta_wh could occur given max_kw, min window, and ±SLACK_WH slack.

    QUANTUM_WH (1) is for wire rounding only. Jump-gate slack stays 1000 Wh so
    whole-kWh ticks (pre-flash / coarse fallback) do not trip the 5 kW / 15 min
    confirm path. The 5 kW×window term still dominates real jumps.
    """
    if delta_wh < 0:
        return False
    window_s = max(elapsed_s, MIN_PLAUSIBILITY_WINDOW_S)
    allowed = max_kw * 1000.0 * (window_s / 3600.0) + float(SLACK_WH)
    return float(delta_wh) <= allowed + 1e-6


def _finite_wh(raw_wh: float) -> bool:
    return isinstance(raw_wh, (int, float)) and math.isfinite(float(raw_wh))


def on_live_energy(raw_wh: float, when: float | None = None) -> bool:
    """Update day baseline from a LIVE energy_wh. Never raises.

    Returns True only when the reading is *accepted* (snapshots may consume it).

    v0.75: the v0.73 cumulative MAGNETO_ENERGY_MAX_KW gate (vs day start /
    last_distinct) is unchanged. Confirm-before-accept sits on top: a reading
    the old gate accepts is accepted; a decrease or gate reject is held as a
    pending candidate. Confirmation needs ≥3 consistent readings spanning
    ≥10 minutes. A reading the old gate would accept cancels the candidate.
    Rejection warnings are rate-limited (60 s monotonic).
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


def _warn_reject(msg: str, *args: object) -> None:
    global _reject_warned_mono
    now = time.monotonic()
    if (
        _reject_warned_mono is not None
        and now - _reject_warned_mono < _HOOK_WARN_INTERVAL_S
    ):
        return
    _reject_warned_mono = now
    log.warning(msg, *args)


def _clear_pending() -> None:
    global _pending_base_wh, _pending_wh, _pending_first_t, _pending_last_t
    global _pending_count
    _pending_base_wh = None
    _pending_wh = None
    _pending_first_t = None
    _pending_last_t = None
    _pending_count = 0


def _consistent_with_candidate(
    base_wh: int, first_t: float, q: int, t: float, max_kw: float
) -> bool:
    """Cumulative rise from the *first* candidate value over (t − first_t).

    Same cap formula as the 513ae76 gate (max_kw × window + SLACK_WH).
    Readings below the candidate base are inconsistent.
    """
    if q < base_wh:
        return False
    return _plausible(q - base_wh, t - first_t, max_kw)


def _old_gate_same_day(st: EnergyDayState, q: int, t: float, max_kw: float) -> bool:
    """True if 513ae76 would accept as a normal same-day update (not re-baseline)."""
    if q < st.start_wh:
        return False
    if st.last_distinct_wh is not None and q < st.last_distinct_wh:
        return False
    if not _plausible(q - st.start_wh, t - st.start_t, max_kw):
        return False
    if (
        st.last_distinct_wh is not None
        and st.last_distinct_t is not None
        and q != st.last_distinct_wh
        and not _plausible(q - st.last_distinct_wh, t - st.last_distinct_t, max_kw)
    ):
        return False
    return True


def _hold_pending(q: int, t: float, day_iso: str, baseline_wh: int | None) -> bool:
    """Update pending candidate; confirm if ≥3 consistent over ≥10 min. Else False.

    `_pending_base_wh` is the first candidate value (re-baseline target on confirm).
    `_pending_wh` is the latest observed; may climb without moving base.
    Cap consistency is cumulative from base over (t − first_t).
    A gap ≥ CARRY_OVER_S since the last pending reading expires the candidate.
    """
    global _pending_base_wh, _pending_wh, _pending_first_t, _pending_last_t
    global _pending_count
    max_kw = energy_max_kw()
    # Expire stale candidate (MQTT silence ≥ 15 min)
    if (
        _pending_last_t is not None
        and (t - _pending_last_t) >= CARRY_OVER_S
    ):
        _clear_pending()
    if (
        _pending_base_wh is not None
        and _pending_first_t is not None
        and _consistent_with_candidate(
            _pending_base_wh, _pending_first_t, q, t, max_kw
        )
    ):
        _pending_count += 1
        _pending_last_t = t
        if q > _pending_wh:
            _pending_wh = q  # climb latest only; base stays
        if (
            _pending_count >= CONFIRM_MIN_COUNT
            and (t - _pending_first_t) >= CONFIRM_MIN_SPAN_S
        ):
            return True  # caller confirms/rebaselines to _pending_base_wh
        _warn_reject(
            "energy today: hold pending (count=%s) day=%s baseline_wh=%s reading_wh=%s",
            _pending_count,
            day_iso,
            baseline_wh,
            q,
        )
        return False
    # Replace / start candidate
    _pending_base_wh = q
    _pending_wh = q
    _pending_first_t = t
    _pending_last_t = t
    _pending_count = 1
    _warn_reject(
        "energy today: hold pending (count=1) day=%s baseline_wh=%s reading_wh=%s",
        day_iso,
        baseline_wh,
        q,
    )
    return False



def fine_seen() -> bool:
    """Sticky rEa+ transition flag (tests / diagnostics)."""
    return _fine_seen


def ingest_health_energy() -> dict[str, object]:
    """v0.82: memory-only energy-ingest counters for GET /telemetry/mystique/ingest."""
    return {
        "fine_seen": bool(_fine_seen),
        "last_absorb": None if _last_absorb is None else dict(_last_absorb),
        "coarse_hold": {
            "messages": int(_coarse_hold_messages),
            "episodes": int(_coarse_hold_episodes),
            "last_t": _coarse_hold_last_t,
        },
        "rebaseline": {
            "count": int(_rebaseline_count),
            "last": None if _last_rebaseline is None else dict(_last_rebaseline),
        },
    }


def _log_rea_transition_once() -> None:
    global _transition_logged
    if _transition_logged:
        return
    _transition_logged = True
    log.warning("energy today: rEa+ transition")


def _maybe_absorb_transition(st: EnergyDayState, q: int, t: float) -> int:
    """One-shot: first off-grid accepted live after on-grid history.

    If gap ≤ TRANSITION_GAP_S, raise start_wh by exact step so today is unchanged.
    Always sets fine_seen + partial; never re-arms.
    Returns absorbed step Wh (0 if none).
    """
    global _fine_seen, _last_absorb
    if _fine_seen:
        return 0
    if int(q) % OLD_GRID_WH == 0:
        return 0
    # First off-grid accepted value
    last_wh = st.last_live_wh
    last_t = st.last_live_t
    step = 0
    absorbed = False
    gap_s = None
    if last_t is not None:
        gap_s = float(t) - float(last_t)
    delta = None
    if last_wh is not None and q >= last_wh:
        delta = int(q) - int(last_wh)
    if (
        last_wh is not None
        and last_t is not None
        and q >= last_wh
        and (t - last_t) <= TRANSITION_GAP_S
    ):
        cand = int(q) - int(last_wh)
        if cand > 0:
            st.start_wh = int(st.start_wh) + cand
            step = cand
            absorbed = True
    _fine_seen = True
    st.partial = True
    _log_rea_transition_once()
    # When not absorbed, record the real Wh step accepted as consumption (not 0).
    step_wh = int(step) if absorbed else int(delta or 0)
    _last_absorb = {
        "t": float(t),
        "step_wh": step_wh,
        "gap_s": None if gap_s is None else float(gap_s),
        "absorbed": bool(absorbed),
    }
    if absorbed:
        log.info(
            "energy today: rEa+ absorb step=%s start_wh=%s reading_wh=%s",
            step,
            st.start_wh,
            q,
        )
    return step



def _notify_hours(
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
    """Best-effort hour bucket update (isolated; never affects accept)."""
    try:
        from app import energy_hours as eh

        eh.on_accepted(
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
        log.warning("energy hours hook isolated: %s", type(exc).__name__)


def _note_rebaseline(prior_wh: int | None, to_wh: int, t: float) -> None:
    """v0.82: lifetime confirm counter + last event (decrease|jump, signed delta)."""
    global _rebaseline_count, _last_rebaseline
    from_wh = int(prior_wh) if prior_wh is not None else int(to_wh)
    to_i = int(to_wh)
    delta = to_i - from_wh
    reason = "decrease" if to_i < from_wh else "jump"
    _rebaseline_count += 1
    _last_rebaseline = {
        "t": float(t),
        "reason": reason,
        "delta_wh": int(delta),
        "from_wh": from_wh,
        "to_wh": to_i,
    }


def _apply_accepted(
    q: int,
    t: float,
    tz: ZoneInfo,
    tz_name: str,
    day_start: datetime,
    day_iso: str,
    *,
    rebaseline: bool,
) -> bool:
    """Apply an accepted reading to day state. Always returns True.

    On confirmed re-baseline: start_wh/since from the candidate's *first* value
    and timestamp; last_live is the confirming reading ``q``.
    """
    global _state, _last_accept_was_coarse_hold
    _last_accept_was_coarse_hold = False
    confirm_base = _pending_base_wh
    confirm_first_t = _pending_first_t
    _clear_pending()
    day_start_epoch = day_start.timestamp()
    st = _state

    if st is None or st.day != day_iso or st.tz != tz_name:
        yesterday_start: int | None = None
        yesterday_partial: bool | None = None
        if st is not None and st.tz == tz_name:
            if st.day == _prev_local_day_iso(day_iso, tz):
                yesterday_start = st.start_wh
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
            if not use_carry:
                yesterday_partial = True
            elif yesterday_partial is None:
                yesterday_partial = False

        if rebaseline:
            start_wh = int(confirm_base) if confirm_base is not None else q
            start_t = float(confirm_first_t) if confirm_first_t is not None else t
            # Clamp since/start_t to this local day (reset confirmed across midnight)
            if start_t < day_start_epoch:
                start_t = day_start_epoch
            partial = True
            since = _hhmm_local(tz, start_t)
            # v0.85: confirm on day-open must not seal (confirm_base − old start).
            # Seal prior consumption from last accepted live; align yesterday_start
            # so yesterday_kwh stays that amount after start_wh jumps to confirm_base.
            if yesterday_start is not None and st is not None:
                if st.last_live_wh is not None:
                    prior_seal_wh = max(0, int(st.last_live_wh) - int(st.start_wh))
                else:
                    prior_seal_wh = 0
                yesterday_start = int(start_wh) - int(prior_seal_wh)
                yesterday_partial = True

        prior_last_wh = st.last_live_wh if st is not None else None
        prior_last_t = st.last_live_t if st is not None else None
        _state = EnergyDayState(
            tz=tz_name,
            day=day_iso,
            start_wh=start_wh,
            start_t=start_t,
            partial=partial,
            since=since,
            yesterday_start_wh=yesterday_start,
            yesterday_partial=yesterday_partial,
            last_live_wh=prior_last_wh,
            last_live_t=prior_last_t,
            last_distinct_wh=q,
            last_distinct_t=t,
        )
        absorbed = _maybe_absorb_transition(_state, q, t)
        # First fine on day-open with carry: absorb raises start_wh; keep yesterday
        # kWh stable and mark yesterday partial (step must not inflate yesterday).
        if absorbed and use_carry:
            _state.yesterday_partial = True
            if _state.yesterday_start_wh is not None:
                _state.yesterday_start_wh = int(_state.yesterday_start_wh) + int(
                    absorbed
                )
        # v0.85: seal prior Lisbon day into energy_days (authoritative overwrite)
        if yesterday_start is not None and st is not None:
            try:
                from app import energy_days as edays

                prior_iso = st.day
                ysw = _state.yesterday_start_wh
                if ysw is not None:
                    wh_delta = max(0, int(_state.start_wh) - int(ysw))
                    edays.seal_day(
                        prior_iso,
                        wh_delta,
                        bool(
                            _state.yesterday_partial
                            if _state.yesterday_partial is not None
                            else True
                        ),
                    )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "energy days seal isolated: %s", type(exc).__name__
                )
        _state.last_live_wh = q
        _state.last_live_t = t
        _state.last_distinct_wh = q
        _state.last_distinct_t = t
        if rebaseline:
            # confirm_base is the new baseline; prior is last accepted before confirm
            _note_rebaseline(prior_last_wh, int(confirm_base) if confirm_base is not None else q, t)
        _notify_hours(
            day_iso=day_iso,
            tz_name=tz_name,
            tz=tz,
            q=q,
            t=t,
            absorbed=int(absorbed),
            rebaseline=rebaseline,
            prev_day_iso=(
                st.day if st is not None and st.tz == tz_name else None
            ),
            day_open=True,
            baseline_wh=int(_state.start_wh),
            day_partial=bool(_state.partial),
        )
        return True

    assert st is not None
    if rebaseline:
        base = int(confirm_base) if confirm_base is not None else q
        first_t = float(confirm_first_t) if confirm_first_t is not None else t
        if first_t < day_start_epoch:
            first_t = day_start_epoch
        prior_wh = st.last_live_wh
        _note_rebaseline(prior_wh, base, t)
        log.warning(
            "energy today: re-baseline (confirmed) day=%s start_wh=%s reading_wh=%s",
            st.day,
            base,
            q,
        )
        old_start = int(st.start_wh)
        # Keep yesterday_kwh stable: shift yesterday_start by the same delta as start_wh.
        if st.yesterday_start_wh is not None:
            st.yesterday_start_wh = int(st.yesterday_start_wh) + (int(base) - old_start)
        st.start_wh = base
        st.start_t = first_t
        st.partial = True
        st.since = _hhmm_local(tz, first_t)
        st.last_distinct_wh = q
        st.last_distinct_t = t
        st.last_live_wh = q
        st.last_live_t = t
        _notify_hours(
            day_iso=day_iso,
            tz_name=tz_name,
            tz=tz,
            q=q,
            t=t,
            absorbed=0,
            rebaseline=True,
            prev_day_iso=None,
            baseline_wh=int(st.start_wh),
            day_partial=True,
        )
        return True

    absorbed = _maybe_absorb_transition(st, q, t)
    if st.last_distinct_wh is None or q != st.last_distinct_wh:
        st.last_distinct_wh = q
        st.last_distinct_t = t
    st.last_live_wh = q
    st.last_live_t = t
    _notify_hours(
        day_iso=day_iso,
        tz_name=tz_name,
        tz=tz,
        q=q,
        t=t,
        absorbed=int(absorbed),
        rebaseline=False,
        prev_day_iso=None,
    )
    return True



def _is_coarse_floor_fallback(st: EnergyDayState, q: int) -> bool:
    """True when fine_seen and q is the on-grid floor of last_distinct.

    ESP reboot with failed fine-verify republishes floor(last/1000)*1000; that
    must not look like a decrease / re-baseline candidate.
    """
    if not _fine_seen:
        return False
    if st.last_distinct_wh is None:
        return False
    if int(q) % OLD_GRID_WH != 0:
        return False
    floor_wh = (int(st.last_distinct_wh) // OLD_GRID_WH) * OLD_GRID_WH
    return int(q) == floor_wh


def _on_live_energy_inner(raw_wh: float, when: float | None) -> bool:
    """Return True if the reading is accepted for snapshots / last_live chain."""
    global _state, _coarse_hold_messages, _coarse_hold_episodes, _coarse_hold_last_t
    global _last_accept_was_coarse_hold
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
    st = _state

    # --- Day open / first reading ---
    if st is None or st.day != day_iso or st.tz != tz_name:
        # Gate vs prior last_live (confirm-before-accept on top of day-open)
        if (
            st is not None
            and st.last_live_wh is not None
            and st.last_live_t is not None
        ):
            prior_ok = q >= st.last_live_wh and _plausible(
                q - st.last_live_wh, t - st.last_live_t, max_kw
            )
            if not prior_ok:
                confirmed = _hold_pending(q, t, day_iso, st.last_live_wh)
                if confirmed:
                    return _apply_accepted(
                        q, t, tz, tz_name, day_start, day_iso, rebaseline=True
                    )
                return False
        return _apply_accepted(
            q, t, tz, tz_name, day_start, day_iso, rebaseline=False
        )

    # --- Same day: v0.73 cumulative gate first ---
    assert st is not None
    # Coarse fallback after rEa+: on-grid floor of last_distinct is unchanged.
    if _is_coarse_floor_fallback(st, q):
        st.last_live_t = t
        _clear_pending()
        _coarse_hold_messages += 1
        if not _last_accept_was_coarse_hold:
            _coarse_hold_episodes += 1
        _last_accept_was_coarse_hold = True
        _coarse_hold_last_t = float(t)
        try:
            from app import energy_hours as eh

            eh.touch_meter_on_hold(t)
        except Exception:  # noqa: BLE001
            pass
        return True
    if _old_gate_same_day(st, q, t, max_kw):
        return _apply_accepted(
            q, t, tz, tz_name, day_start, day_iso, rebaseline=False
        )

    # Gate reject or decrease → candidate
    confirmed = _hold_pending(q, t, day_iso, st.last_live_wh)
    if confirmed:
        return _apply_accepted(
            q, t, tz, tz_name, day_start, day_iso, rebaseline=True
        )
    return False


def effective_meter_wh(current_raw_wh: float) -> int | None:
    """Wh reading after pending/coarse masks (shared by /today and /days)."""
    if not _finite_wh(current_raw_wh):
        return None
    st = _state
    if st is None:
        return None
    q = quantize_wh(float(current_raw_wh))
    if _pending_wh is not None and st.last_live_wh is not None:
        return int(st.last_live_wh)
    if (
        _fine_seen
        and st.last_live_wh is not None
        and int(q) % OLD_GRID_WH == 0
        and int(q) == (int(st.last_live_wh) // OLD_GRID_WH) * OLD_GRID_WH
        and int(q) < int(st.last_live_wh)
    ):
        return int(st.last_live_wh)
    return int(q)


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
    em = effective_meter_wh(float(current_raw_wh))
    if em is None:
        return None
    q = int(em)
    today_kwh = kwh_tenths(q - st.start_wh)
    yesterday_kwh: float | None = None
    yesterday_partial: bool | None = None
    if st.yesterday_start_wh is not None:
        yesterday_kwh = kwh_tenths(st.start_wh - st.yesterday_start_wh)
        yesterday_partial = (
            bool(st.yesterday_partial) if st.yesterday_partial is not None else False
        )
    as_of = datetime.fromtimestamp(now, tz=timezone.utc).astimezone(tz)
    return {
        "tz": tz_name,
        "day_start": iso_offset(day_start),
        "today_kwh": float(today_kwh),
        "partial": bool(st.partial),
        "since": st.since,
        "yesterday_kwh": yesterday_kwh,
        "yesterday_partial": yesterday_partial,
        "as_of": iso_offset(as_of),
    }
