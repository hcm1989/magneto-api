"""v1.110: read-only Sabretooth DHT history from the existing in-memory ring.

Pure ``build_dht_history`` plus lock-safe ``get_dht_history_snapshot``. Zero I/O,
zero mutation of ``mc._dht_stats``, and zero MQTT publish/subscribe. The 24 h
eligibility predicate is shared by the 503 check, ``last``, and ``ring``:
``isfinite(mono, wall, value)`` and ``prune_cutoff <= mono <= now_mono``.
"""
from __future__ import annotations

import math
import time
from datetime import datetime, timezone, tzinfo

from app.leaf_health import DHT_FIELDS, api_mqtt_block, counter_block

SCHEMA_VERSION = 1
SOURCE = "dht_stats_ring"
PRUNE_S = 86400.0
TOP_KEYS: tuple[str, ...] = (
    "schema_version",
    "source",
    "as_of",
    "as_of_t",
    "window_s",
    "covered_s",
    "complete",
    "truncated",
    "counter",
    "api_mqtt",
    "last",
    "temperature_c",
    "humidity_pct",
    "ring",
)
FIELD_KEYS: tuple[str, ...] = ("count", "min", "max", "last", "samples")
LAST_KEYS: tuple[str, ...] = (
    "temperature_c",
    "humidity_pct",
    "last_live_at",
    "last_live_at_t",
    "age_s",
)
RING_KEYS: tuple[str, ...] = (
    "cap",
    "kept_temperature_c",
    "kept_humidity_pct",
    "truncated_24h",
)


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float | None, tz: tzinfo | None) -> str | None:
    if wall is None:
        return None
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def eligible(mono: float, wall: float, value: float, prune_cutoff: float, now_mono: float) -> bool:
    """N-1: one 24 h predicate for the 503 check, last, and ring."""
    return (
        math.isfinite(mono)
        and math.isfinite(wall)
        and math.isfinite(value)
        and prune_cutoff <= mono <= now_mono
    )


def _eligible_points(
    ring: tuple[tuple[float, float, float], ...] | list[tuple[float, float, float]],
    prune_cutoff: float,
    now_mono: float,
) -> list[tuple[float, float, float]]:
    out: list[tuple[float, float, float]] = []
    for mono, wall, value in ring:
        if eligible(float(mono), float(wall), float(value), prune_cutoff, now_mono):
            out.append((float(mono), float(wall), float(value)))
    return out


def _field_series(
    pts: list[tuple[float, float, float]],
    ws: float,
    now_mono: float,
) -> dict[str, object]:
    samples: list[list[float]] = []
    values: list[float] = []
    for mono, wall, value in pts:
        if ws < mono <= now_mono:
            samples.append([round(float(wall), 3), float(value)])
            values.append(float(value))
    if not values:
        return {"count": 0, "min": None, "max": None, "last": None, "samples": []}
    return {
        "count": len(samples),
        "min": min(values),
        "max": max(values),
        "last": values[-1],
        "samples": samples,
    }


def build_dht_history(
    temperature_ring: tuple[tuple[float, float, float], ...] | list[tuple[float, float, float]],
    humidity_ring: tuple[tuple[float, float, float], ...] | list[tuple[float, float, float]],
    dropped_mono: dict[str, float | None],
    *,
    start_mono: float,
    start_wall: float,
    cap: int,
    now_mono: float,
    now_wall: float,
    link_down_for_s: float | None,
    grace_s: float,
    tz: tzinfo | None,
    window_s: int,
) -> dict[str, object] | None:
    """History body, or None when the 24 h ring has zero eligible live samples.

    Never mutates the rings or ``dropped_mono``. Window membership is
    ``ws < mono <= now_mono`` (parity with ``DhtStats._field_window``).
    """
    now_mono = float(now_mono)
    now_wall = float(now_wall)
    window_s = int(window_s)
    prune_cutoff = now_mono - PRUNE_S
    ws = now_mono - float(window_s)
    rings = {
        "temperature_c": _eligible_points(temperature_ring, prune_cutoff, now_mono),
        "humidity_pct": _eligible_points(humidity_ring, prune_cutoff, now_mono),
    }
    if not rings["temperature_c"] and not rings["humidity_pct"]:
        return None

    last: dict[str, object] = {}
    newest_mono = None
    newest_wall = None
    for field in DHT_FIELDS:
        pts = rings[field]
        last[field] = pts[-1][2] if pts else None
        if pts and (newest_mono is None or pts[-1][0] > newest_mono):
            newest_mono, newest_wall = pts[-1][0], pts[-1][1]
    last["last_live_at"] = _iso(newest_wall, tz)
    last["last_live_at_t"] = None if newest_wall is None else round(float(newest_wall), 3)
    last["age_s"] = None if newest_mono is None else _r1(max(0.0, now_mono - newest_mono))

    uptime = max(0.0, now_mono - float(start_mono))
    covered = min(float(window_s), uptime)
    truncated = any(dm is not None and dm >= ws for dm in dropped_mono.values())
    body: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "as_of": _iso(now_wall, tz),
        "as_of_t": round(float(now_wall), 3),
        "window_s": window_s,
        "covered_s": _r1(covered),
        "complete": bool(covered >= window_s and not truncated),
        "truncated": bool(truncated),
        "counter": counter_block(float(start_wall), float(start_mono), now_mono, tz),
        "api_mqtt": api_mqtt_block(link_down_for_s, float(grace_s)),
        "last": last,
        "temperature_c": _field_series(rings["temperature_c"], ws, now_mono),
        "humidity_pct": _field_series(rings["humidity_pct"], ws, now_mono),
        "ring": {
            "cap": int(cap),
            "kept_temperature_c": len(rings["temperature_c"]),
            "kept_humidity_pct": len(rings["humidity_pct"]),
            "truncated_24h": any(
                dm is not None and dm >= now_mono - 86400 for dm in dropped_mono.values()
            ),
        },
    }
    return body


async def get_dht_history_snapshot(window_s: int) -> dict[str, object] | None:
    """Lock-safe linearizable snapshot; compute the body after releasing ``mc._lock``."""
    from app import energy_today as et
    from app import mqtt_cache as mc

    tz = et.load_zone()
    grace = mc.link_grace_s()
    async with mc._lock:
        stats = mc._dht_stats
        temperature_ring = tuple(stats.rings["temperature_c"])
        humidity_ring = tuple(stats.rings["humidity_pct"])
        dropped_mono = dict(stats._dropped_mono)
        start_mono = stats.start_mono
        start_wall = stats.start_wall
        cap = stats.cap
        now_mono = mc._clock()
        now_wall = time.time()
        link_down_for_s = mc.link_down_for_s()
    return build_dht_history(
        temperature_ring,
        humidity_ring,
        dropped_mono,
        start_mono=start_mono,
        start_wall=start_wall,
        cap=cap,
        now_mono=now_mono,
        now_wall=now_wall,
        link_down_for_s=link_down_for_s,
        grace_s=grace,
        tz=tz,
        window_s=window_s,
    )
