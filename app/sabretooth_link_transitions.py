"""v1.119: read-only Sabretooth link-health transitions from the existing in-memory ring.

Pure ``build_link_health_transitions`` plus lock-safe
``get_sabretooth_link_transitions_snapshot``. Zero I/O, zero mutation of
``mc._st_link``, and zero MQTT imports at module top-level. Reads never call
``_prune()`` and never mutate the ring or ``_anchor``.
"""
from __future__ import annotations

import math
import time
from datetime import datetime, timezone, tzinfo

from app.sabretooth_link import TOPIC, _Seg

SCHEMA_VERSION = 1
SOURCE = "sabretooth_link_ring"
PRUNE_S = 86400.0
VALID_KINDS: tuple[str, ...] = (
    "flip_online",
    "flip_offline",
    "baseline_online",
    "baseline_offline",
    "api_down",
    "api_up",
)
COUNTED_KINDS: tuple[str, ...] = ("flip_online", "flip_offline")
TOP_KEYS: tuple[str, ...] = (
    "schema_version",
    "source",
    "topic",
    "as_of",
    "as_of_t",
    "state",
    "stale_reason",
    "window_s",
    "limit",
    "covered_s",
    "complete",
    "total_in_window",
    "returned",
    "truncated",
    "limit_truncated",
    "ring_truncated",
    "order",
    "counter",
    "api_mqtt",
    "ring",
    "transitions",
)
ITEM_KEYS: tuple[str, ...] = (
    "seq",
    "at",
    "t",
    "age_s",
    "kind",
    "counted",
    "from_state",
    "to_state",
    "api_down_before",
    "api_down_after",
)
COUNTER_KEYS: tuple[str, ...] = (
    "boot_t",
    "start",
    "uptime_s",
    "first_status_at",
    "memory_only",
    "reset_on_restart",
)
API_MQTT_KEYS: tuple[str, ...] = (
    "link",
    "down_for_s",
    "grace_s",
    "disconnects_total",
)
RING_KEYS: tuple[str, ...] = ("cap", "kept", "truncated_24h")


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float | None, tz: tzinfo | None) -> str | None:
    if wall is None:
        return None
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def _finite_cap_drop(cap_dropped_mono: float | None) -> float | None:
    if cap_dropped_mono is None:
        return None
    value = float(cap_dropped_mono)
    if not math.isfinite(value):
        return None
    return value


def build_link_health_transitions(
    ring: tuple[tuple[float, float, str], ...] | list[tuple[float, float, str]],
    *,
    anchor_obs: str,
    anchor_api_down: bool,
    cap: int,
    start_mono: float,
    start_wall: float,
    first_status_wall: float | None,
    cap_dropped_mono: float | None,
    disconnects_total: int,
    now_mono: float,
    now_wall: float,
    link_down_for_s: float | None,
    grace_s: float,
    state: str,
    stale_reason: str | None,
    tz: tzinfo | None,
    window_s: int,
    limit: int,
) -> dict[str, object]:
    """Pure transitions body from a lock-consistent shallow copy.

    Never mutates ``ring`` or the copied anchor. Window membership is
    ``ws < mono <= now_mono``. Expired ``mono < prune_cutoff`` entries are
    folded into state and omitted from ``ring.kept`` and ``transitions``.
    """
    now_mono = float(now_mono)
    now_wall = float(now_wall)
    window_s = int(window_s)
    limit = int(limit)
    prune_cutoff = now_mono - PRUNE_S
    ws = now_mono - float(window_s)
    dropped = _finite_cap_drop(cap_dropped_mono)

    seg = _Seg(str(anchor_obs), bool(anchor_api_down))
    kept = 0
    in_window: list[dict[str, object]] = []
    for mono_raw, wall_raw, kind_raw in ring:
        try:
            mono = float(mono_raw)
            wall = float(wall_raw)
        except (TypeError, ValueError):
            continue
        kind = str(kind_raw)
        if not (math.isfinite(mono) and math.isfinite(wall)) or kind not in VALID_KINDS:
            continue
        if mono > now_mono:
            continue
        if mono < prune_cutoff:
            seg.apply(kind)
            continue
        kept += 1
        from_state = seg.obs
        api_down_before = bool(seg.api_down)
        seg.apply(kind)
        item = {
            "seq": kept,
            "at": _iso(wall, tz),
            "t": round(wall, 3),
            "age_s": _r1(max(0.0, now_mono - mono)),
            "kind": kind,
            "counted": kind in COUNTED_KINDS,
            "from_state": from_state,
            "to_state": seg.obs,
            "api_down_before": api_down_before,
            "api_down_after": bool(seg.api_down),
        }
        if ws < mono <= now_mono:
            in_window.append(item)

    in_window_rev = list(reversed(in_window))
    total_in_window = len(in_window)
    transitions = in_window_rev[:limit]
    returned = len(transitions)
    limit_truncated = bool(total_in_window > limit)
    ring_truncated = bool(dropped is not None and dropped >= ws)
    truncated = bool(limit_truncated or ring_truncated)
    covered = min(float(window_s), max(0.0, now_mono - float(start_mono)))
    complete = bool(covered >= window_s and not ring_truncated)
    truncated_24h = bool(dropped is not None and dropped >= now_mono - 86400.0)

    body: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "topic": TOPIC,
        "as_of": _iso(now_wall, tz),
        "as_of_t": round(now_wall, 3),
        "state": state,
        "stale_reason": stale_reason,
        "window_s": window_s,
        "limit": limit,
        "covered_s": _r1(covered),
        "complete": complete,
        "total_in_window": total_in_window,
        "returned": returned,
        "truncated": truncated,
        "limit_truncated": limit_truncated,
        "ring_truncated": ring_truncated,
        "order": "newest_first",
        "counter": {
            "boot_t": round(float(start_wall), 3),
            "start": _iso(float(start_wall), tz),
            "uptime_s": _r1(max(0.0, now_mono - float(start_mono))),
            "first_status_at": _iso(first_status_wall, tz),
            "memory_only": True,
            "reset_on_restart": True,
        },
        "api_mqtt": {
            "link": "up" if link_down_for_s is None else "down",
            "down_for_s": None if link_down_for_s is None else _r1(link_down_for_s),
            "grace_s": float(grace_s),
            "disconnects_total": int(disconnects_total),
        },
        "ring": {
            "cap": int(cap),
            "kept": kept,
            "truncated_24h": truncated_24h,
        },
        "transitions": transitions,
    }
    return body


async def get_sabretooth_link_transitions_snapshot(
    window_s: int, limit: int
) -> dict[str, object]:
    """Lock-safe linearizable snapshot; compute the body after releasing ``mc._lock``."""
    from app import energy_today as et
    from app import mqtt_cache as mc

    tz = et.load_zone()
    grace = mc.link_grace_s()
    async with mc._lock:
        tracker = mc._st_link
        ring = tuple(tracker.ring)
        anchor_obs = tracker._anchor.obs
        anchor_api_down = tracker._anchor.api_down
        cap = tracker.cap
        start_mono = tracker.start_mono
        start_wall = tracker.start_wall
        first_status_wall = tracker.first_status_wall
        cap_dropped_mono = tracker._cap_dropped_mono
        disconnects_total = tracker.disconnects_total
        now_mono = mc._clock()
        now_wall = time.time()
        down = mc.link_down_for_s()
        state, stale_reason = tracker.state(down, grace)
    return build_link_health_transitions(
        ring,
        anchor_obs=anchor_obs,
        anchor_api_down=anchor_api_down,
        cap=cap,
        start_mono=start_mono,
        start_wall=start_wall,
        first_status_wall=first_status_wall,
        cap_dropped_mono=cap_dropped_mono,
        disconnects_total=disconnects_total,
        now_mono=now_mono,
        now_wall=now_wall,
        link_down_for_s=down,
        grace_s=grace,
        state=state,
        stale_reason=stale_reason,
        tz=tz,
        window_s=window_s,
        limit=limit,
    )
