"""v1.143 - read-only load-shed DRY-RUN trigger progress and flap-cap window.

Pure builder plus one locked getter. Copies Engine trigger scalars and shed_times
element by element under the existing mqtt_cache lock; shaping runs after release.
Read-only: never ticks the engine, never mutates trig/shed_times/gate, never
prunes on read, never touches relays.

Lock discipline: the getter takes exactly one mc._lock acquisition
(app/mqtt_cache.py:185). The power-sample writer (_loadshed_on_power) is
synchronous and does not take _lock; it is safe because it runs on the single
event loop with no await between the read and the write. Sibling readers and
the events tick do take mc._lock. Zero awaits inside the getter's lock, zero
nested lock, O(len(shed_times)) synchronous tuple copy.
"""
from __future__ import annotations

from app import loadshed_config as cfg
from app import mqtt_cache as mc

TOP_KEYS = (
    "schema_version",
    "mode",
    "config_error",
    "table_n",
    "gate",
    "held_reason",
    "dryrun",
    "as_of",
    "warn_w",
    "clear_w",
    "hold_s",
    "clear_hold_s",
    "max_gap_s",
    "last_w",
    "last_sample_age_s",
    "sample_gap_broken",
    "raised",
    "warn_run",
    "clear_run",
    "flap",
)
RUN_KEYS = (
    "active",
    "started_at",
    "held_s",
    "remaining_s",
    "met",
)
FLAP_KEYS = (
    "sheds_last_hour",
    "max_sheds_per_hour",
    "window_s",
    "remaining_slots",
    "capped",
    "oldest_counted_age_s",
    "next_slot_free_in_s",
    "next_slot_free_at",
)
_INACTIVE_RUN = {
    "active": False,
    "started_at": None,
    "held_s": None,
    "remaining_s": None,
    "met": False,
}


def _wall(now_mono, now_wall, stamp):
    return round(float(now_wall) - (float(now_mono) - float(stamp)), 3)


def _age(now_mono, stamp):
    if stamp is None:
        return None
    return round(max(0.0, float(now_mono) - float(stamp)), 3)


def _ordered(keys, mapping):
    return {k: mapping[k] for k in keys}


def _inactive_run():
    return _ordered(RUN_KEYS, _INACTIVE_RUN)


def _run(start, last_t, now_mono, now_wall, threshold):
    if start is None or last_t is None:
        return _inactive_run()
    held = round(max(0.0, float(last_t) - float(start)), 3)
    remaining = round(max(0.0, float(threshold) - held), 3)
    return _ordered(
        RUN_KEYS,
        {
            "active": True,
            "started_at": _wall(now_mono, now_wall, start),
            "held_s": held,
            "remaining_s": remaining,
            "met": held >= float(threshold),
        },
    )


def _flap(now_mono, now_wall, shed_times, window_s, max_sheds):
    in_window = tuple(t for t in shed_times if (float(now_mono) - float(t)) < float(window_s))
    n = len(in_window)
    remaining_slots = max(0, int(max_sheds) - n)
    capped = n >= int(max_sheds)
    if n == 0:
        oldest_counted_age_s = None
        next_slot_free_in_s = None
        next_slot_free_at = None
    else:
        oldest = min(in_window)
        elapsed = float(now_mono) - float(oldest)
        oldest_counted_age_s = round(max(0.0, elapsed), 3)
        next_slot_free_in_s = round(min(float(window_s), max(0.0, float(window_s) - elapsed)), 3)
        next_slot_free_at = _wall(now_mono, now_wall, float(oldest) + float(window_s))
    return _ordered(
        FLAP_KEYS,
        {
            "sheds_last_hour": n,
            "max_sheds_per_hour": int(max_sheds),
            "window_s": float(window_s),
            "remaining_slots": remaining_slots,
            "capped": capped,
            "oldest_counted_age_s": oldest_counted_age_s,
            "next_slot_free_in_s": next_slot_free_in_s,
            "next_slot_free_at": next_slot_free_at,
        },
    )


def build_loadshed_trigger(snap):
    """Shape the trigger snapshot. ``snap`` clocks are caller-supplied."""
    mode = snap["mode"]
    now_mono = float(snap["now_mono"])
    now_wall = float(snap["now_wall"])
    warn_w = float(cfg.WARN_W)
    clear_w = float(cfg.CLEAR_W)
    hold_s = float(cfg.HOLD_S)
    clear_hold_s = float(cfg.CLEAR_HOLD_S)
    max_gap_s = float(cfg.MAX_GAP_S)
    as_of = round(now_wall, 3)
    window_s = float(cfg.FLAP_WINDOW_S)
    max_sheds = int(cfg.MAX_SHEDS_PER_HOUR)

    if mode != "dryrun":
        return _ordered(
            TOP_KEYS,
            {
                "schema_version": 1,
                "mode": mode,
                "config_error": snap["config_error"],
                "table_n": int(snap["table_n"]),
                "gate": "off",
                "held_reason": None,
                "dryrun": True,
                "as_of": as_of,
                "warn_w": warn_w,
                "clear_w": clear_w,
                "hold_s": hold_s,
                "clear_hold_s": clear_hold_s,
                "max_gap_s": max_gap_s,
                "last_w": None,
                "last_sample_age_s": None,
                "sample_gap_broken": False,
                "raised": False,
                "warn_run": _inactive_run(),
                "clear_run": _inactive_run(),
                "flap": _flap(now_mono, now_wall, (), window_s, max_sheds),
            },
        )

    prev_t = snap["prev_t"]
    last_t = snap["last_t"]
    last_w = snap["last_w"]
    sample_gap_broken = prev_t is not None and (now_mono - float(prev_t) > max_gap_s)
    last_w_out = None if last_w is None else round(float(last_w), 1)
    last_sample_age_s = _age(now_mono, last_t)
    raised = False if sample_gap_broken else bool(snap["raised"])
    if sample_gap_broken:
        warn_run = _inactive_run()
        clear_run = _inactive_run()
    else:
        warn_run = (
            _run(snap["run_start"], last_t, now_mono, now_wall, hold_s)
            if snap["run_start"] is not None
            else _inactive_run()
        )
        clear_run = (
            _run(snap["low_start"], last_t, now_mono, now_wall, clear_hold_s)
            if snap["low_start"] is not None
            else _inactive_run()
        )
    flap = _flap(now_mono, now_wall, snap["shed_times"], window_s, max_sheds)
    return _ordered(
        TOP_KEYS,
        {
            "schema_version": 1,
            "mode": mode,
            "config_error": snap["config_error"],
            "table_n": int(snap["table_n"]),
            "gate": snap["gate"],
            "held_reason": snap["held_reason"],
            "dryrun": True,
            "as_of": as_of,
            "warn_w": warn_w,
            "clear_w": clear_w,
            "hold_s": hold_s,
            "clear_hold_s": clear_hold_s,
            "max_gap_s": max_gap_s,
            "last_w": last_w_out,
            "last_sample_age_s": last_sample_age_s,
            "sample_gap_broken": sample_gap_broken,
            "raised": raised,
            "warn_run": warn_run,
            "clear_run": clear_run,
            "flap": flap,
        },
    )


async def get_loadshed_trigger_snapshot():
    """One lock-consistent copy of engine trigger/flap state, then pure shaping."""
    async with mc._lock:  # exactly one; refresh + element-wise copy are sync; no Await inside
        eng = mc._loadshed_engine()
        mode, config_error, table_n = mc._ls_mode, mc._ls_error, mc._ls_table_n
        now_mono = float(mc._clock())
        now_wall = float(mc.time.time())
        if eng is None:
            gate = "off"
            held_reason = None
            raised = False
            run_start = None
            low_start = None
            prev_t = None
            last_t = None
            last_w = None
            shed_times = ()
        else:
            gate = eng.gate
            held_reason = eng.held_reason
            raised = bool(eng.trig.raised)
            run_start = eng.trig.run_start
            low_start = eng.trig.low_start
            prev_t = eng.trig.prev_t
            last_t = eng.trig.last_t
            last_w = eng.trig.last_w
            shed_times = tuple(float(t) for t in eng.shed_times)
        snap = {
            "mode": mode,
            "config_error": config_error,
            "table_n": table_n,
            "now_mono": now_mono,
            "now_wall": now_wall,
            "gate": gate,
            "held_reason": held_reason,
            "raised": raised,
            "run_start": run_start,
            "low_start": low_start,
            "prev_t": prev_t,
            "last_t": last_t,
            "last_w": last_w,
            "shed_times": shed_times,
        }
    return build_loadshed_trigger(snap)
