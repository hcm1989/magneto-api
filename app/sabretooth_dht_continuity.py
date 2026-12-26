"""v1.125: read-only Sabretooth DHT receive-gap continuity from the existing ring.

Pure ``build_dht_continuity`` plus lock-safe
``get_sabretooth_dht_continuity_snapshot``. Zero I/O, zero mutation or pruning
of ``mc._dht_stats`` / ``mc._events``, and zero MQTT imports. Detection uses
monotonic time; wall time is display and API-gap attribution only.
"""
from __future__ import annotations

import math
import time
from datetime import datetime, timezone, tzinfo

from app.dht_history import eligible
from app.leaf_health import DHT_FIELDS, DHT_RING_CAP, api_mqtt_block, counter_block
from app.mystique_continuity import _is_api, mqtt_down_intervals

SCHEMA_VERSION = 1
SOURCE = "dht_stats_ring"
PRUNE_S = 86400.0
DEFAULT_THRESHOLD_S = 30.0
TEMP_TOPIC = "qe/asteroid-m/sabretooth/dht/temperature"
HUM_TOPIC = "qe/asteroid-m/sabretooth/dht/humidity"

TOP_KEYS: tuple[str, ...] = (
    "schema_version",
    "source",
    "topics",
    "as_of",
    "as_of_t",
    "gap_threshold_s",
    "window_s",
    "limit",
    "counter",
    "api_mqtt",
    "window",
    "ring",
    "order",
    "truncated",
    "limit_truncated",
    "ring_truncated",
    "temperature_c",
    "humidity_pct",
)
FIELD_KEYS: tuple[str, ...] = (
    "samples",
    "first_sample_t",
    "last_sample_t",
    "last_age_s",
    "open",
    "total_gaps",
    "returned",
    "api_gaps",
    "sensor_gaps",
    "gap_s",
    "api_gap_s",
    "max_gap_s",
    "truncated",
    "limit_truncated",
    "ring_truncated",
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
WINDOW_KEYS: tuple[str, ...] = ("window_s", "covered_s", "complete")
RING_KEYS: tuple[str, ...] = (
    "cap",
    "kept_temperature_c",
    "kept_humidity_pct",
    "truncated_24h",
)


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float, tz: tzinfo | None) -> str:
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def _threshold(raw: float) -> float:
    value = float(raw)
    if (not math.isfinite(value)) or value <= 0.0:
        return DEFAULT_THRESHOLD_S
    return value


def _eligible_points(
    ring: tuple[tuple[float, float, float], ...] | list[tuple[float, float, float]],
    prune_cutoff: float,
    now_mono: float,
) -> list[tuple[float, float, float]]:
    out: list[tuple[float, float, float]] = []
    for mono, wall, value in ring:
        if eligible(float(mono), float(wall), float(value), prune_cutoff, now_mono):
            out.append((float(mono), float(wall), float(value)))
    out.sort(key=lambda item: item[0])
    return out


def _wall_of(
    mono: float,
    *,
    now_mono: float,
    now_wall: float,
    sample_wall: float | None,
) -> float:
    if sample_wall is not None:
        return float(sample_wall)
    return float(now_wall) - (float(now_mono) - float(mono))


def _holes_for_field(
    eligible_pts: list[tuple[float, float, float]],
    *,
    dropped: float | None,
    ws: float,
    now_mono: float,
    start_mono: float,
    threshold: float,
) -> tuple[list[dict[str, object]], list[tuple[float, float, float]], bool, bool]:
    """Return chronological holes, window points, ring_truncated, has_tail_hole."""
    ring_truncated = dropped is not None and float(dropped) >= ws
    coverage_start = max(ws, float(start_mono))
    if ring_truncated and eligible_pts and eligible_pts[0][0] > coverage_start:
        coverage_start = eligible_pts[0][0]
    pts = [item for item in eligible_pts if ws < item[0] <= now_mono]
    holes: list[dict[str, object]] = []
    has_tail_hole = False

    def add_hole(
        m0: float,
        m1: float,
        *,
        wall0: float | None,
        wall1: float | None,
        tail: bool,
    ) -> None:
        holes.append(
            {
                "m0": float(m0),
                "m1": float(m1),
                "wall0": wall0,
                "wall1": wall1,
                "tail": bool(tail),
            }
        )

    if not pts:
        if (not ring_truncated) and (now_mono - coverage_start > threshold):
            add_hole(coverage_start, now_mono, wall0=None, wall1=None, tail=True)
            has_tail_hole = True
        return holes, pts, ring_truncated, has_tail_hole

    if (not ring_truncated) and (pts[0][0] - coverage_start > threshold):
        add_hole(coverage_start, pts[0][0], wall0=None, wall1=pts[0][1], tail=False)

    for left, right in zip(pts, pts[1:]):
        if right[0] - left[0] > threshold:
            add_hole(left[0], right[0], wall0=left[1], wall1=right[1], tail=False)

    if now_mono - pts[-1][0] > threshold:
        add_hole(pts[-1][0], now_mono, wall0=pts[-1][1], wall1=None, tail=True)
        has_tail_hole = True

    return holes, pts, ring_truncated, has_tail_hole


def _shape_field(
    holes: list[dict[str, object]],
    pts: list[tuple[float, float, float]],
    *,
    ring_truncated: bool,
    has_tail_hole: bool,
    now_mono: float,
    now_wall: float,
    boot_t: float,
    intervals: list[tuple[float, float]],
    limit: int,
    tz: tzinfo | None,
) -> dict[str, object]:
    items: list[dict[str, object]] = []
    api_gaps = 0
    sensor_gaps = 0
    sensor_s = 0.0
    api_s = 0.0
    max_dur: float | None = None
    total = len(holes)
    for idx, hole in enumerate(holes):
        m0 = float(hole["m0"])
        m1 = float(hole["m1"])
        t0 = _wall_of(
            m0,
            now_mono=now_mono,
            now_wall=now_wall,
            sample_wall=hole["wall0"] if isinstance(hole["wall0"], float) else None,
        )
        t1 = _wall_of(
            m1,
            now_mono=now_mono,
            now_wall=now_wall,
            sample_wall=hole["wall1"] if isinstance(hole["wall1"], float) else None,
        )
        dur = m1 - m0
        kind = "api_gap" if _is_api(t0, t1, boot_t, intervals) else "sensor_gap"
        if kind == "api_gap":
            api_gaps += 1
            api_s += dur
        else:
            sensor_gaps += 1
            sensor_s += dur
        if max_dur is None or dur > max_dur:
            max_dur = dur
        items.append(
            {
                "seq": idx + 1,
                "kind": kind,
                "start": _iso(t0, tz),
                "end": _iso(t1, tz),
                "t0": t0,
                "t1": t1,
                "dur_s": dur,
                "start_age_s": _r1(max(0.0, now_mono - m0)),
                "open": bool(has_tail_hole and idx == total - 1),
            }
        )
    newest_first = list(reversed(items))
    gaps_out = newest_first[: int(limit)]
    limit_truncated = bool(total > int(limit))
    truncated = bool(limit_truncated or ring_truncated)
    first_t = None if not pts else round(float(pts[0][1]), 3)
    last_t = None if not pts else round(float(pts[-1][1]), 3)
    last_age = None if not pts else _r1(now_mono - pts[-1][0])
    return {
        "samples": len(pts),
        "first_sample_t": first_t,
        "last_sample_t": last_t,
        "last_age_s": last_age,
        "open": bool(has_tail_hole),
        "total_gaps": total,
        "returned": len(gaps_out),
        "api_gaps": api_gaps,
        "sensor_gaps": sensor_gaps,
        "gap_s": _r1(sensor_s),
        "api_gap_s": _r1(api_s),
        "max_gap_s": None if max_dur is None else _r1(max_dur),
        "truncated": truncated,
        "limit_truncated": limit_truncated,
        "ring_truncated": bool(ring_truncated),
        "gaps": gaps_out,
    }


def build_dht_continuity(
    temperature_ring: tuple[tuple[float, float, float], ...] | list[tuple[float, float, float]],
    humidity_ring: tuple[tuple[float, float, float], ...] | list[tuple[float, float, float]],
    dropped_mono: dict[str, float | None],
    events: list[dict] | None,
    *,
    start_mono: float,
    start_wall: float,
    cap: int,
    now_mono: float,
    now_wall: float,
    boot_t: float,
    link_down_for_s: float | None,
    grace_s: float,
    threshold: float,
    tz: tzinfo | None,
    window_s: int,
    limit: int,
) -> dict[str, object] | None:
    """Continuity body, or None when neither 24 h ring has an eligible live sample.

    Never mutates the rings, ``dropped_mono``, or ``events``. Window membership
    is ``ws < mono <= now_mono``. ``window.complete`` compares unrounded
    ``covered >= window_s`` (Teca N-1). ``gap_s`` / ``api_gap_s`` / ``max_gap_s``
    are rounded to 1 decimal (Teca N-2); ``dur_s``, ``t0``, and ``t1`` stay
    unrounded.
    """
    now_mono = float(now_mono)
    now_wall = float(now_wall)
    window_s = int(window_s)
    limit = int(limit)
    prune_cutoff = now_mono - PRUNE_S
    ws = now_mono - float(window_s)
    rings = {
        "temperature_c": _eligible_points(temperature_ring, prune_cutoff, now_mono),
        "humidity_pct": _eligible_points(humidity_ring, prune_cutoff, now_mono),
    }
    if not rings["temperature_c"] and not rings["humidity_pct"]:
        return None

    thresh = _threshold(threshold)
    api_link_down = link_down_for_s is not None
    intervals = mqtt_down_intervals(
        list(events or []),
        boot_t=float(boot_t),
        as_of_t=now_wall,
        api_link_down=api_link_down,
    )

    fields: dict[str, dict[str, object]] = {}
    any_limit = False
    any_ring = False
    for field in DHT_FIELDS:
        dropped = dropped_mono.get(field)
        holes, pts, ring_truncated, has_tail = _holes_for_field(
            rings[field],
            dropped=None if dropped is None else float(dropped),
            ws=ws,
            now_mono=now_mono,
            start_mono=float(start_mono),
            threshold=thresh,
        )
        block = _shape_field(
            holes,
            pts,
            ring_truncated=ring_truncated,
            has_tail_hole=has_tail,
            now_mono=now_mono,
            now_wall=now_wall,
            boot_t=float(boot_t),
            intervals=intervals,
            limit=limit,
            tz=tz,
        )
        fields[field] = block
        any_limit = any_limit or bool(block["limit_truncated"])
        any_ring = any_ring or bool(block["ring_truncated"])

    uptime = max(0.0, now_mono - float(start_mono))
    covered = min(float(window_s), uptime)
    truncated_24h = any(
        dm is not None and float(dm) >= now_mono - PRUNE_S for dm in dropped_mono.values()
    )
    body: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "topics": {"temperature_c": TEMP_TOPIC, "humidity_pct": HUM_TOPIC},
        "as_of": _iso(now_wall, tz),
        "as_of_t": round(float(now_wall), 3),
        "gap_threshold_s": _r1(thresh),
        "window_s": window_s,
        "limit": limit,
        "counter": counter_block(float(start_wall), float(start_mono), now_mono, tz),
        "api_mqtt": api_mqtt_block(link_down_for_s, float(grace_s)),
        "window": {
            "window_s": window_s,
            "covered_s": _r1(covered),
            "complete": bool(covered >= window_s and not any_ring),
        },
        "ring": {
            "cap": int(cap) if cap else DHT_RING_CAP,
            "kept_temperature_c": len(rings["temperature_c"]),
            "kept_humidity_pct": len(rings["humidity_pct"]),
            "truncated_24h": bool(truncated_24h),
        },
        "order": "newest_first",
        "truncated": bool(any_limit or any_ring),
        "limit_truncated": bool(any_limit),
        "ring_truncated": bool(any_ring),
        "temperature_c": fields["temperature_c"],
        "humidity_pct": fields["humidity_pct"],
    }
    return body


async def get_sabretooth_dht_continuity_snapshot(
    window_s: int, limit: int
) -> dict[str, object] | None:
    """Lock-safe linearizable snapshot; compute the body after releasing ``mc._lock``."""
    from app import energy_today as et
    from app import mqtt_cache as mc

    tz = et.load_zone()
    grace = mc.link_grace_s()
    threshold = mc.stale_ttl_s()
    async with mc._lock:
        stats = mc._dht_stats
        temperature_ring = tuple(stats.rings["temperature_c"])
        humidity_ring = tuple(stats.rings["humidity_pct"])
        dropped_mono = dict(stats._dropped_mono)
        start_mono = stats.start_mono
        start_wall = stats.start_wall
        cap = stats.cap
        events = [dict(ev) for ev in mc._events]
        boot_t = float(mc._boot_t)
        boot_mono = float(mc._boot_mono)
        now_mono = mc._clock()
        now_wall = time.time()
        link_down_for_s = mc.link_down_for_s()
    return build_dht_continuity(
        temperature_ring,
        humidity_ring,
        dropped_mono,
        events,
        start_mono=start_mono,
        start_wall=start_wall,
        cap=cap,
        now_mono=now_mono,
        now_wall=now_wall,
        boot_t=boot_t,
        link_down_for_s=link_down_for_s,
        grace_s=grace,
        threshold=threshold,
        tz=tz,
        window_s=window_s,
        limit=limit,
    )
