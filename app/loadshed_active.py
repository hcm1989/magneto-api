"""v1.137 - read-only load-shed DRY-RUN active would-shed set.

Pure builder plus one locked getter. Copies Engine shed/timer/trigger state under
the existing mqtt_cache lock; shaping runs after release. Read-only: never ticks
the engine, never mutates shed/timers/gate, never touches relays.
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
    "active_n",
    "settle_s",
    "restore_cooldown_s",
    "clear_hold_s",
    "max_gap_s",
    "last_shed_age_s",
    "last_restore_age_s",
    "next_restore_k",
    "restore_blockers",
    "restore_ready",
    "min_on_blocked",
    "active",
)
ENTRY_KEYS = (
    "shed_seq",
    "shed_order",
    "slot",
    "k",
    "label",
    "min_off_s",
    "min_on_s",
    "shed_at",
    "dwell_s",
    "min_off_remaining_s",
    "min_off_met",
    "next_restore",
)
BLOCK_KEYS = (
    "k",
    "shed_order",
    "restored_at",
    "since_restore_s",
    "min_on_s",
    "min_on_remaining_s",
)
BLOCKER_ORDER = (
    "gate",
    "raised",
    "clear_run",
    "restore_cooldown",
    "settle",
    "min_off",
)


def _wall(now_mono, now_wall, stamp):
    return round(float(now_wall) - (float(now_mono) - float(stamp)), 3)


def _age(now_mono, stamp):
    if stamp is None:
        return None
    return round(max(0.0, float(now_mono) - float(stamp)), 3)


def _clear_run_ok(now_mono, prev_t, low_start, last_t):
    if prev_t is None or (float(now_mono) - float(prev_t) > cfg.MAX_GAP_S):
        return False
    if low_start is None or last_t is None:
        return False
    if float(last_t) - float(low_start) < cfg.CLEAR_HOLD_S:
        return False
    return True


def build_loadshed_active(snap):
    """Shape the active would-shed snapshot. ``snap`` clocks are caller-supplied."""
    mode = snap["mode"]
    now_mono = float(snap["now_mono"])
    now_wall = float(snap["now_wall"])
    settle_s = float(cfg.SETTLE_S)
    restore_cooldown_s = float(cfg.RESTORE_COOLDOWN_S)
    clear_hold_s = float(cfg.CLEAR_HOLD_S)
    max_gap_s = float(cfg.MAX_GAP_S)
    as_of = round(now_wall, 3)

    if mode != "dryrun":
        return {
            "schema_version": 1,
            "mode": mode,
            "config_error": snap["config_error"],
            "table_n": int(snap["table_n"]),
            "gate": "off",
            "held_reason": None,
            "dryrun": True,
            "as_of": as_of,
            "active_n": 0,
            "settle_s": settle_s,
            "restore_cooldown_s": restore_cooldown_s,
            "clear_hold_s": clear_hold_s,
            "max_gap_s": max_gap_s,
            "last_shed_age_s": None,
            "last_restore_age_s": None,
            "next_restore_k": None,
            "restore_blockers": [],
            "restore_ready": False,
            "min_on_blocked": [],
            "active": [],
        }

    table = tuple(dict(e) for e in snap["table"])
    by_k = {e["k"]: e for e in table}
    shed = list(snap["shed"])
    shed_at = dict(snap["shed_at"])
    restored_at = dict(snap["restored_at"])
    gate = snap["gate"]
    held_reason = snap["held_reason"]
    last_shed_t = snap["last_shed_t"]
    last_restore_t = snap["last_restore_t"]
    raised = bool(snap["raised"])
    prev_t = snap["prev_t"]
    low_start = snap["low_start"]
    last_t = snap["last_t"]

    active = []
    n = len(shed)
    for i, k in enumerate(shed):
        e = by_k[k]
        stamp = shed_at[k]
        dwell = max(0.0, now_mono - float(stamp))
        min_off_s = int(e.get("min_off_s", 0))
        active.append(
            {
                "shed_seq": i + 1,
                "shed_order": int(e["shed_order"]),
                "slot": int(e["slot"]),
                "k": k,
                "label": e.get("label", ""),
                "min_off_s": min_off_s,
                "min_on_s": int(e.get("min_on_s", 0)),
                "shed_at": _wall(now_mono, now_wall, stamp),
                "dwell_s": round(dwell, 3),
                "min_off_remaining_s": round(max(0.0, min_off_s - dwell), 3),
                "min_off_met": dwell >= min_off_s,
                "next_restore": i == n - 1,
            }
        )

    min_on_blocked = []
    shed_set = set(shed)
    for e in table:
        k = e["k"]
        r = restored_at.get(k)
        min_on_s = int(e.get("min_on_s", 0))
        if r is None or k in shed_set:
            continue
        since = now_mono - float(r)
        if since < min_on_s:
            min_on_blocked.append(
                {
                    "k": k,
                    "shed_order": int(e["shed_order"]),
                    "restored_at": _wall(now_mono, now_wall, r),
                    "since_restore_s": round(max(0.0, since), 3),
                    "min_on_s": min_on_s,
                    "min_on_remaining_s": round(max(0.0, min_on_s - since), 3),
                }
            )

    restore_blockers = []
    if active:
        if gate != "ok":
            restore_blockers.append("gate")
        elif raised:
            restore_blockers.append("raised")
        elif not _clear_run_ok(now_mono, prev_t, low_start, last_t):
            restore_blockers.append("clear_run")
        if last_restore_t is not None and (now_mono - float(last_restore_t) < cfg.RESTORE_COOLDOWN_S):
            restore_blockers.append("restore_cooldown")
        if last_shed_t is not None and (now_mono - float(last_shed_t) < cfg.SETTLE_S):
            restore_blockers.append("settle")
        if not active[-1]["min_off_met"]:
            restore_blockers.append("min_off")

    active_n = len(active)
    return {
        "schema_version": 1,
        "mode": mode,
        "config_error": snap["config_error"],
        "table_n": int(snap["table_n"]),
        "gate": gate,
        "held_reason": held_reason,
        "dryrun": True,
        "as_of": as_of,
        "active_n": active_n,
        "settle_s": settle_s,
        "restore_cooldown_s": restore_cooldown_s,
        "clear_hold_s": clear_hold_s,
        "max_gap_s": max_gap_s,
        "last_shed_age_s": _age(now_mono, last_shed_t),
        "last_restore_age_s": _age(now_mono, last_restore_t),
        "next_restore_k": shed[-1] if shed else None,
        "restore_blockers": restore_blockers,
        "restore_ready": active_n > 0 and restore_blockers == [],
        "min_on_blocked": min_on_blocked,
        "active": active,
    }


async def get_loadshed_active_snapshot():
    """One lock-consistent copy of engine shed/timer/trigger state, then pure shaping."""
    async with mc._lock:  # exactly one; refresh + copies are sync; no Await inside
        eng = mc._loadshed_engine()
        mode, config_error, table_n = mc._ls_mode, mc._ls_error, mc._ls_table_n
        now_mono = float(mc._clock())
        now_wall = float(mc.time.time())
        if eng is None:
            gate = "off"
            held_reason = None
            table = ()
            shed = []
            shed_at = {}
            restored_at = {}
            last_shed_t = None
            last_restore_t = None
            raised = False
            prev_t = None
            low_start = None
            last_t = None
        else:
            gate = eng.gate
            held_reason = eng.held_reason
            table = tuple(dict(e) for e in eng.table)
            shed = list(eng.shed)
            shed_at = dict(eng.shed_at)
            restored_at = dict(eng.restored_at)
            last_shed_t = eng.last_shed_t
            last_restore_t = eng.last_restore_t
            raised = bool(eng.trig.raised)
            prev_t = eng.trig.prev_t
            low_start = eng.trig.low_start
            last_t = eng.trig.last_t
        snap = {
            "mode": mode,
            "config_error": config_error,
            "table_n": table_n,
            "now_mono": now_mono,
            "now_wall": now_wall,
            "gate": gate,
            "held_reason": held_reason,
            "table": table,
            "shed": shed,
            "shed_at": shed_at,
            "restored_at": restored_at,
            "last_shed_t": last_shed_t,
            "last_restore_t": last_restore_t,
            "raised": raised,
            "prev_t": prev_t,
            "low_start": low_start,
            "last_t": last_t,
        }
    return build_loadshed_active(snap)
