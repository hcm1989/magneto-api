"""v1.140: read-only Sabretooth link-health completed online sessions.

Pure ``build_link_health_sessions`` plus lock-safe
``get_sabretooth_link_sessions_snapshot``. Zero I/O, zero mutation of
``mc._st_link``, and zero MQTT imports at module top-level. Reads never call
``snapshot()`` or ``_prune()`` and never mutate ``ring``, ``sessions``,
``_session_start``, ``_anchor``, or persisted state. Source of truth is
``tracker.sessions``, not a ring rebuild.
"""
from __future__ import annotations

import statistics
import time
from datetime import datetime, timezone, tzinfo

from app.sabretooth_link import SCHEMA_VERSION, TOPIC

SOURCE = "sabretooth_link_sessions"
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
    "total_sessions",
    "returned",
    "truncated",
    "order",
    "summary",
    "open_session",
    "counter",
    "api_mqtt",
    "sessions",
)
SUMMARY_KEYS: tuple[str, ...] = ("complete", "last_s", "min_s", "median_s", "max_s")
ITEM_KEYS: tuple[str, ...] = (
    "seq",
    "started_at",
    "started_t",
    "ended_at",
    "ended_t",
    "duration_s",
    "ended_age_s",
)
OPEN_KEYS: tuple[str, ...] = ("started_at", "started_t", "elapsed_s")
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


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float | None, tz: tzinfo | None) -> str | None:
    if wall is None:
        return None
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def _wall(now_mono: float, now_wall: float, mono: float) -> float:
    return float(now_wall) - (float(now_mono) - float(mono))


def build_link_health_sessions(
    sessions: tuple[tuple[float, float], ...] | list[tuple[float, float]],
    *,
    open_start_mono: float | None,
    start_mono: float,
    start_wall: float,
    first_status_wall: float | None,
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
    """Pure sessions body from a lock-consistent copy.

    Never mutates ``sessions``. Window membership is by end time, inclusive:
    ``now_mono - window_s <= end <= now_mono``. ``seq`` is the 1-based
    chronological index in the window (oldest = 1), assigned before ``limit``.
    Newest first is reverse completion order; equal ``end_mono`` keeps the
    later-inserted session first. No clock reads.
    """
    now_mono = float(now_mono)
    now_wall = float(now_wall)
    window_s = int(window_s)
    limit = int(limit)
    ws = now_mono - float(window_s)

    in_window: list[tuple[float, float]] = []
    for end_raw, length_raw in sessions:
        end = float(end_raw)
        length = float(length_raw)
        if ws <= end <= now_mono:
            in_window.append((end, length))

    total_sessions = len(in_window)
    lengths = [length for _end, length in in_window]
    if not lengths:
        summary: dict[str, object] = {
            "complete": 0,
            "last_s": None,
            "min_s": None,
            "median_s": None,
            "max_s": None,
        }
    else:
        summary = {
            "complete": total_sessions,
            "last_s": _r1(lengths[-1]),
            "min_s": _r1(min(lengths)),
            "median_s": _r1(statistics.median(lengths)),
            "max_s": _r1(max(lengths)),
        }

    chronological: list[dict[str, object]] = []
    for seq, (end, length) in enumerate(in_window, start=1):
        start = end - length
        start_wall_s = _wall(now_mono, now_wall, start)
        end_wall_s = _wall(now_mono, now_wall, end)
        chronological.append(
            {
                "seq": seq,
                "started_at": _iso(start_wall_s, tz),
                "started_t": round(start_wall_s, 3),
                "ended_at": _iso(end_wall_s, tz),
                "ended_t": round(end_wall_s, 3),
                "duration_s": _r1(length),
                "ended_age_s": _r1(max(0.0, now_mono - end)),
            }
        )

    newest_first = list(reversed(chronological))
    returned_sessions = newest_first[:limit]
    returned = len(returned_sessions)
    truncated = bool(total_sessions > limit)
    covered = min(float(window_s), max(0.0, now_mono - float(start_mono)))
    complete = bool(covered >= window_s)

    if open_start_mono is None:
        open_session: dict[str, object] | None = None
    else:
        open_mono = float(open_start_mono)
        open_wall = _wall(now_mono, now_wall, open_mono)
        open_session = {
            "started_at": _iso(open_wall, tz),
            "started_t": round(open_wall, 3),
            "elapsed_s": _r1(max(0.0, now_mono - open_mono)),
        }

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
        "total_sessions": total_sessions,
        "returned": returned,
        "truncated": truncated,
        "order": "newest_first",
        "summary": summary,
        "open_session": open_session,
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
        "sessions": returned_sessions,
    }
    return body


async def get_sabretooth_link_sessions_snapshot(
    window_s: int, limit: int
) -> dict[str, object]:
    """Lock-safe linearizable snapshot; compute the body after releasing ``mc._lock``."""
    from app import energy_today as et
    from app import mqtt_cache as mc

    tz = et.load_zone()
    grace = mc.link_grace_s()
    async with mc._lock:
        tracker = mc._st_link
        sessions = tuple((float(end), float(length)) for end, length in tracker.sessions)
        open_start_mono = (
            None if tracker._session_start is None else float(tracker._session_start)
        )
        start_mono = tracker.start_mono
        start_wall = tracker.start_wall
        first_status_wall = tracker.first_status_wall
        disconnects_total = tracker.disconnects_total
        now_mono = mc._clock()
        now_wall = time.time()
        down = mc.link_down_for_s()
        state, stale_reason = tracker.state(down, grace)
    return build_link_health_sessions(
        sessions,
        open_start_mono=open_start_mono,
        start_mono=start_mono,
        start_wall=start_wall,
        first_status_wall=first_status_wall,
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
