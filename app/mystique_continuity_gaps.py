"""v1.122: read-only Mystique power_w continuity gaps from the frozen classifier.

Pure ``build_continuity_gaps`` plus lock-safe
``get_mystique_continuity_gaps_snapshot``. Classification is delegated to
``mystique_continuity._assemble`` so the aggregate body and the hole list come
from the same computation. Zero I/O, zero mutation of ``mc._power_history`` /
``mc._events``, and zero MQTT imports at module top-level.
"""
from __future__ import annotations

import time
from datetime import tzinfo

from app.mystique_continuity import _assemble, _iso

TOP_KEYS: tuple[str, ...] = (
    "schema_version",
    "source",
    "topic",
    "as_of",
    "as_of_t",
    "gap_threshold_s",
    "window_s",
    "limit",
    "counter",
    "api_mqtt",
    "window",
    "ring",
    "total_gaps",
    "returned",
    "truncated",
    "limit_truncated",
    "ring_truncated",
    "order",
    "gaps",
)
ITEM_KEYS: tuple[str, ...] = (
    "seq",
    "kind",
    "start",
    "end",
    "t0",
    "t1",
    "dur_s",
    "start_age_s",
    "open",
)


def _r1(value: float) -> float:
    return round(float(value), 1)


def build_continuity_gaps(
    body: dict[str, object],
    gaps: list[dict[str, object]],
    *,
    limit: int,
    tz: tzinfo | None,
) -> dict[str, object]:
    """Shape the classified hole list newest-first. Never mutates ``body`` or ``gaps``."""
    chronological = list(gaps)
    total_gaps = len(chronological)
    limit = int(limit)
    as_of_t = float(body["as_of_t"])
    window = body["window"]
    ring = body["ring"]
    # N-1: a tail hole exists iff the classifier closed the open session.
    # ``open`` is true only on that newest tail hole, never on a leading or
    # internal hole whose ``t1`` happens to equal ``as_of_t``.
    has_tail_hole = window["sessions"]["open"] == 0
    items: list[dict[str, object]] = []
    for idx, hole in enumerate(chronological):
        t0 = float(hole["t0"])
        t1 = float(hole["t1"])
        items.append(
            {
                "seq": idx + 1,
                "kind": hole["kind"],
                "start": _iso(t0, tz),
                "end": _iso(t1, tz),
                "t0": t0,
                "t1": t1,
                "dur_s": float(hole["dur_s"]),
                "start_age_s": _r1(max(0.0, as_of_t - t0)),
                "open": bool(has_tail_hole and idx == total_gaps - 1),
            }
        )
    newest_first = list(reversed(items))
    gaps_out = newest_first[:limit]
    returned = len(gaps_out)
    limit_truncated = bool(total_gaps > limit)
    ring_truncated = bool(ring["truncated"])
    truncated = bool(limit_truncated or ring_truncated)
    out: dict[str, object] = {
        "schema_version": body["schema_version"],
        "source": body["source"],
        "topic": body["topic"],
        "as_of": body["as_of"],
        "as_of_t": body["as_of_t"],
        "gap_threshold_s": body["gap_threshold_s"],
        "window_s": window["window_s"],
        "limit": limit,
        "counter": body["counter"],
        "api_mqtt": body["api_mqtt"],
        "window": window,
        "ring": ring,
        "total_gaps": total_gaps,
        "returned": returned,
        "truncated": truncated,
        "limit_truncated": limit_truncated,
        "ring_truncated": ring_truncated,
        "order": "newest_first",
        "gaps": gaps_out,
    }
    return out


async def get_mystique_continuity_gaps_snapshot(
    window_s: int, limit: int
) -> dict[str, object] | None:
    """Lock-safe linearizable snapshot; classify after releasing ``mc._lock``.

    Copies the same inputs as ``get_mystique_continuity_snapshot``. Does not
    prune, mutate, persist, or publish. None when no power_w sample falls
    inside the requested window (route detail: no power_w history yet).
    """
    from app import energy_today as et
    from app import mqtt_cache as mc

    tz = et.load_zone()
    grace = mc.link_grace_s()
    threshold = mc.power_stale_ttl_s()
    async with mc._lock:
        samples = list(mc._power_history)
        events = [dict(ev) for ev in mc._events]
        boot_t = float(mc._boot_t)
        boot_mono = float(mc._boot_mono)
        now_mono = mc._clock()
        down = mc.link_down_for_s()
        as_of = time.time()
        ring_len = len(mc._power_history)
    built = _assemble(
        samples,
        events,
        as_of_t=as_of,
        window_s=int(window_s),
        gap_threshold_s=threshold,
        boot_t=boot_t,
        boot_mono=boot_mono,
        now_mono=now_mono,
        link_down_for_s=down,
        grace_s=grace,
        tz=tz,
        ring_len=ring_len,
        ring_cap=mc.POWER_HISTORY_MAXLEN,
        history_window_s=int(mc.POWER_HISTORY_WINDOW_S),
        topic=mc.POWER_TOPIC,
    )
    if built is None:
        return None
    body, gaps = built
    return build_continuity_gaps(body, gaps, limit=int(limit), tz=tz)
