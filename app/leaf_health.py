"""v1.50: in-memory leaf ages + Sabretooth DHT window stats (pure; no I/O, no asyncio, no MQTT).

Fed by app/mqtt_cache.py at the one place every valid live (retain=0) payload is stamped
(_live_at / _live_wall_at). Retained replays are never counted. Clocks are injected
(monotonic for every age and window, wall for display only). Nothing is persisted:
counters reset on restart. No new topic, no publish.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone, tzinfo

SCHEMA_VERSION = 1
DHT_RING_CAP = 10800  # per field; 24 h at the 10 s DHT cadence is 8640 (box_io.cpp:16)
WINDOWS: tuple[tuple[str, int], ...] = (("1h", 3600), ("24h", 86400))
_PRUNE_S = 86400.0
DHT_FIELDS: tuple[str, ...] = ("temperature_c", "humidity_pct")


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float | None, tz: tzinfo | None) -> str | None:
    if wall is None:
        return None
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def split_topic(topic: str) -> tuple[str, str]:
    """('mystique', 'power_w') from qe/asteroid-m/mystique/power_w; ('apocalypse', 'status') from qe/apocalypse/status."""
    parts = topic.split("/")
    if len(parts) >= 4 and parts[0] == "qe" and parts[1] == "asteroid-m":
        return parts[2], "/".join(parts[3:])
    if len(parts) >= 3 and parts[0] == "qe":
        return parts[1], "/".join(parts[2:])
    return "other", topic


def counter_block(start_wall: float, start_mono: float, now_mono: float, tz: tzinfo | None) -> dict[str, object]:
    return {
        "boot_t": round(float(start_wall), 3),
        "start": _iso(start_wall, tz),
        "uptime_s": _r1(max(0.0, now_mono - start_mono)),
        "memory_only": True,
        "reset_on_restart": True,
    }


def api_mqtt_block(link_down_for_s: float | None, grace_s: float) -> dict[str, object]:
    return {
        "link": "up" if link_down_for_s is None else "down",
        "down_for_s": None if link_down_for_s is None else _r1(link_down_for_s),
        "grace_s": float(grace_s),
    }


def leaves_age_body(
    topics: tuple[str, ...],
    live_at: dict[str, float],
    live_wall_at: dict[str, float],
    live_count: dict[str, int],
    *,
    now_mono: float,
    now_wall: float,
    start_mono: float,
    start_wall: float,
    link_down_for_s: float | None,
    grace_s: float,
    tz: tzinfo | None,
) -> dict[str, object]:
    leaves: list[dict[str, object]] = []
    devices: dict[str, dict[str, object]] = {}
    for topic in topics:
        dev, leaf = split_topic(topic)
        mono = live_at.get(topic)
        wall = live_wall_at.get(topic) if mono is not None else None
        age = None if mono is None else _r1(max(0.0, now_mono - mono))
        leaves.append({
            "device": dev,
            "leaf": leaf,
            "topic": topic,
            "live_count": int(live_count.get(topic, 0)),
            "last_live_at": _iso(wall, tz),
            "last_live_at_t": None if wall is None else round(float(wall), 3),
            "age_s": age,
        })
        d = devices.setdefault(dev, {"leaves": 0, "heard_live": 0, "newest_age_s": None,
                                     "newest_leaf": None, "oldest_age_s": None})
        d["leaves"] = int(d["leaves"]) + 1
        if age is not None:
            d["heard_live"] = int(d["heard_live"]) + 1
            if d["newest_age_s"] is None or age < d["newest_age_s"]:
                d["newest_age_s"] = age
                d["newest_leaf"] = leaf
            if d["oldest_age_s"] is None or age > d["oldest_age_s"]:
                d["oldest_age_s"] = age
    return {
        "schema_version": SCHEMA_VERSION,
        "as_of": _iso(now_wall, tz),
        "as_of_t": round(float(now_wall), 3),
        "counter": counter_block(start_wall, start_mono, now_mono, tz),
        "api_mqtt": api_mqtt_block(link_down_for_s, grace_s),
        "devices": devices,
        "leaves": leaves,
    }


class DhtStats:
    """Live DHT samples per field in a capped ring (mono, wall, value), pruned at 24 h."""

    def __init__(self, start_mono: float, start_wall: float, *, cap: int = DHT_RING_CAP) -> None:
        self.reset(start_mono, start_wall, cap=cap)

    def reset(self, start_mono: float, start_wall: float, *, cap: int = DHT_RING_CAP) -> None:
        self.cap = int(cap)
        self.start_mono = float(start_mono)
        self.start_wall = float(start_wall)
        self.rings: dict[str, deque[tuple[float, float, float]]] = {f: deque() for f in DHT_FIELDS}
        self._dropped_mono: dict[str, float | None] = {f: None for f in DHT_FIELDS}

    def on_sample(self, field: str, value: float, mono: float, wall: float) -> None:
        ring = self.rings[field]
        self._prune(mono)
        if len(ring) >= self.cap:
            old = ring.popleft()
            dm = self._dropped_mono[field]
            if dm is None or old[0] > dm:
                self._dropped_mono[field] = old[0]
        ring.append((float(mono), float(wall), float(value)))

    def _prune(self, now_mono: float) -> None:
        cutoff = now_mono - _PRUNE_S
        for ring in self.rings.values():
            while ring and ring[0][0] < cutoff:
                ring.popleft()

    def has_samples(self) -> bool:
        return any(self.rings.values())

    def _field_window(self, field: str, ws: float, now_mono: float, tz: tzinfo | None) -> dict[str, object]:
        pts = [p for p in self.rings[field] if ws < p[0] <= now_mono]
        if not pts:
            return {"samples": 0, "min": None, "min_at": None, "max": None, "max_at": None,
                    "mean": None, "last": None}
        lo = min(pts, key=lambda p: p[2])  # first occurrence of the minimum
        hi = max(pts, key=lambda p: p[2])  # first occurrence of the maximum
        return {
            "samples": len(pts),
            "min": lo[2],
            "min_at": _iso(lo[1], tz),
            "max": hi[2],
            "max_at": _iso(hi[1], tz),
            "mean": _r1(sum(p[2] for p in pts) / len(pts)),
            "last": pts[-1][2],
        }

    def _window(self, now_mono: float, window_s: int, tz: tzinfo | None) -> dict[str, object]:
        uptime = max(0.0, now_mono - self.start_mono)
        covered = min(float(window_s), uptime)
        ws = now_mono - window_s
        truncated = any(dm is not None and dm >= ws for dm in self._dropped_mono.values())
        temps = [p[0] for p in self.rings["temperature_c"] if ws < p[0] <= now_mono]
        gaps = [b - a for a, b in zip(temps, temps[1:])]
        out: dict[str, object] = {
            "window_s": int(window_s),
            "covered_s": _r1(covered),
            "complete": bool(covered >= window_s and not truncated),
        }
        for f in DHT_FIELDS:
            out[f] = self._field_window(f, ws, now_mono, tz)
        out["max_gap_s"] = _r1(max(gaps)) if gaps else None
        return out

    def snapshot(
        self,
        now_mono: float,
        now_wall: float,
        link_down_for_s: float | None,
        grace_s: float,
        tz: tzinfo | None,
    ) -> dict[str, object]:
        self._prune(now_mono)
        last: dict[str, object] = {}
        newest_mono = None
        newest_wall = None
        for f in DHT_FIELDS:
            ring = self.rings[f]
            last[f] = ring[-1][2] if ring else None
            if ring and (newest_mono is None or ring[-1][0] > newest_mono):
                newest_mono, newest_wall = ring[-1][0], ring[-1][1]
        last["last_live_at"] = _iso(newest_wall, tz)
        last["last_live_at_t"] = None if newest_wall is None else round(float(newest_wall), 3)
        last["age_s"] = None if newest_mono is None else _r1(max(0.0, now_mono - newest_mono))
        return {
            "schema_version": SCHEMA_VERSION,
            "as_of": _iso(now_wall, tz),
            "as_of_t": round(float(now_wall), 3),
            "counter": counter_block(self.start_wall, self.start_mono, now_mono, tz),
            "api_mqtt": api_mqtt_block(link_down_for_s, grace_s),
            "last": last,
            "windows": {name: self._window(now_mono, ws, tz) for name, ws in WINDOWS},
            "ring": {
                "cap": self.cap,
                "kept_temperature_c": len(self.rings["temperature_c"]),
                "kept_humidity_pct": len(self.rings["humidity_pct"]),
                "truncated_24h": any(dm is not None and dm >= now_mono - 86400
                                     for dm in self._dropped_mono.values()),
            },
        }
