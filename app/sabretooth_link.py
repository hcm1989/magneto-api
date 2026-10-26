"""v1.44: in-memory Sabretooth MQTT link-health tracker (pure; no I/O, no asyncio, no MQTT).

Fed by app/mqtt_cache.py from qe/asteroid-m/sabretooth/status (retained birth + LWT) and from the
API's own broker-link up/down hooks. Clocks are injected (monotonic for every duration, wall for
display only), so tests can fake them. Nothing here is persisted: counters reset on restart.

Counting rules (paper v1.44 §3.2):
- Counted transition: a valid payload that is live (retain=0), not the first status message
  since the API's last connect, and different from last_known_state.
- Baseline (never counted): retain=1, or the first status message since the last connect.
  A baseline sets last_known_state and observed_since, sets since to None.
- changed_across_api_gap: +1 when the first status after an API gap differs from the state
  before the gap. A lower bound: at least 1 real change, possibly 0 if it flapped back.
- Duplicates: live online while online -> repeat_online; live offline while offline ->
  repeat_offline. repeat_online is firmware-dependent and is not a reconnect count.
- No debounce (unlike /events).
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone, tzinfo
import statistics

TOPIC = "qe/asteroid-m/sabretooth/status"
SCHEMA_VERSION = 1
RING_CAP = 8192  # v1.44 H3: fixed in code, not an env var
WINDOWS: tuple[tuple[str, int], ...] = (("1h", 3600), ("24h", 86400))
_PRUNE_S = 86400.0

# Ring entry kinds (mono, wall, kind)
FLIP_ON = "flip_online"  # counted offline -> online
FLIP_OFF = "flip_offline"  # counted online -> offline
BASE_ON = "baseline_online"
BASE_OFF = "baseline_offline"
API_DOWN = "api_down"
API_UP = "api_up"

_VALID = ("online", "offline")


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float | None, tz: tzinfo | None) -> str | None:
    if wall is None:
        return None
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


class _Seg:
    """Observed state for window accounting: online | offline | unknown, plus API link down."""

    __slots__ = ("obs", "api_down")

    def __init__(self, obs: str, api_down: bool) -> None:
        self.obs = obs
        self.api_down = api_down

    def copy(self) -> "_Seg":
        return _Seg(self.obs, self.api_down)

    def apply(self, kind: str) -> None:
        if kind in (FLIP_ON, BASE_ON):
            self.obs = "online"
        elif kind in (FLIP_OFF, BASE_OFF):
            self.obs = "offline"
        elif kind == API_DOWN:
            self.obs = "unknown"
            self.api_down = True
        elif kind == API_UP:
            self.obs = "unknown"
            self.api_down = False


class SabretoothLinkTracker:
    def __init__(
        self,
        start_mono: float,
        start_wall: float,
        *,
        api_link_down: bool = True,
        cap: int = RING_CAP,
    ) -> None:
        self.reset(start_mono, start_wall, api_link_down=api_link_down, cap=cap)

    def reset(
        self,
        start_mono: float,
        start_wall: float,
        *,
        api_link_down: bool = True,
        cap: int = RING_CAP,
    ) -> None:
        """Counter start. The API link is down before the first connect (not a disconnect)."""
        self.cap = int(cap)
        self.start_mono = float(start_mono)
        self.start_wall = float(start_wall)
        self.ring: deque[tuple[float, float, str]] = deque()
        # State that applies just before the oldest kept ring entry (pruned/dropped folded in).
        self._anchor = _Seg("unknown", bool(api_link_down))
        self._cap_dropped_mono: float | None = None
        self.sessions: deque[tuple[float, float]] = deque()  # (end_mono, length_s)
        self._session_start: float | None = None
        self.api_up = not api_link_down
        self.seen_since_connect = False
        self._gap_pending = False
        self._pre_gap_state: str | None = None
        self.last_known_state: str | None = None
        self.since_mono: float | None = None
        self.since_wall: float | None = None
        self.observed_since_mono: float | None = None
        self.observed_since_wall: float | None = None
        self.first_status_wall: float | None = None
        self.online_to_offline = 0
        self.offline_to_online = 0
        self.repeat_online = 0
        self.repeat_offline = 0
        self.baseline_messages = 0
        self.changed_across_api_gap = 0
        self.rejected_payloads = 0
        self.disconnects_total = 0

    # --- inputs -------------------------------------------------------------------------

    def _push(self, mono: float, wall: float, kind: str) -> None:
        self._prune(mono)
        if len(self.ring) >= self.cap:
            old = self.ring.popleft()
            self._anchor.apply(old[2])
            if self._cap_dropped_mono is None or old[0] > self._cap_dropped_mono:
                self._cap_dropped_mono = old[0]
        self.ring.append((float(mono), float(wall), kind))

    def _prune(self, now_mono: float) -> None:
        cutoff = now_mono - _PRUNE_S
        while self.ring and self.ring[0][0] < cutoff:
            old = self.ring.popleft()
            self._anchor.apply(old[2])
        while self.sessions and self.sessions[0][0] < cutoff:
            self.sessions.popleft()

    def on_status(
        self, value: str, retain: bool, first_since_connect: bool, mono: float, wall: float
    ) -> None:
        """A valid online|offline payload (callers reject anything else via on_rejected)."""
        if value not in _VALID:
            self.on_rejected()
            return
        if self.first_status_wall is None:
            self.first_status_wall = float(wall)
        self.seen_since_connect = True
        baseline = bool(retain) or bool(first_since_connect) or self.last_known_state is None
        if baseline:
            if self._gap_pending and self._pre_gap_state is not None and value != self._pre_gap_state:
                self.changed_across_api_gap += 1
            self._gap_pending = False
            self._pre_gap_state = None
            self.baseline_messages += 1
            self.last_known_state = value
            self.since_mono = None
            self.since_wall = None
            self.observed_since_mono = float(mono)
            self.observed_since_wall = float(wall)
            self._session_start = None  # a session that starts from a baseline is not complete
            self._push(mono, wall, BASE_ON if value == "online" else BASE_OFF)
            return
        if value == self.last_known_state:
            if value == "online":
                self.repeat_online += 1
            else:
                self.repeat_offline += 1
            return
        # Counted live transition
        self.last_known_state = value
        self.since_mono = float(mono)
        self.since_wall = float(wall)
        self.observed_since_mono = float(mono)
        self.observed_since_wall = float(wall)
        if value == "online":
            self.offline_to_online += 1
            self._session_start = float(mono)
            self._push(mono, wall, FLIP_ON)
        else:
            self.online_to_offline += 1
            if self._session_start is not None:
                self.sessions.append((float(mono), float(mono) - self._session_start))
            self._session_start = None
            self._push(mono, wall, FLIP_OFF)

    def on_api_link_down(self, mono: float, wall: float) -> None:
        """The API's own broker link went up -> down (retries while down are ignored)."""
        if not self.api_up:
            return
        self.api_up = False
        self.disconnects_total += 1
        self._session_start = None  # a session that crosses an API gap is not complete
        self._gap_pending = True
        self._pre_gap_state = self.last_known_state
        self._push(mono, wall, API_DOWN)

    def on_api_link_up(self, mono: float, wall: float) -> None:
        self.api_up = True
        self.seen_since_connect = False
        self._push(mono, wall, API_UP)

    def on_rejected(self) -> None:
        self.rejected_payloads += 1

    # --- output -------------------------------------------------------------------------

    def _window(self, now_mono: float, window_s: int) -> dict[str, object]:
        uptime = max(0.0, now_mono - self.start_mono)
        covered = min(float(window_s), uptime)
        ws = now_mono - window_s
        seg = self._anchor.copy()
        t = max(ws, self.start_mono)
        on_s = off_s = down_s = 0.0
        o2f = f2o = 0

        def acc(until: float) -> None:
            nonlocal on_s, off_s, down_s
            dur = max(0.0, until - t)
            if seg.obs == "online":
                on_s += dur
            elif seg.obs == "offline":
                off_s += dur
            if seg.api_down:
                down_s += dur

        for mono, _wall, kind in self.ring:
            if mono > now_mono:
                break
            if mono <= ws:
                seg.apply(kind)
                continue
            acc(mono)
            t = max(t, mono)
            seg.apply(kind)
            if kind == FLIP_OFF:
                o2f += 1
            elif kind == FLIP_ON:
                f2o += 1
        acc(now_mono)
        truncated = self._cap_dropped_mono is not None and self._cap_dropped_mono >= ws
        on_r = _r1(on_s)
        off_r = _r1(off_s)
        out: dict[str, object] = {
            "window_s": int(window_s),
            "covered_s": _r1(covered),
            "complete": bool(covered >= window_s and not truncated),
            "online_to_offline": o2f,
            "offline_to_online": f2o,
            "online_s": on_r,
            "offline_s": off_r,
            "unknown_s": _r1(window_s - on_r - off_r),
            "api_link_down_s": _r1(down_s),
        }
        return out

    def _sessions_24h(self, now_mono: float) -> dict[str, object]:
        ws = now_mono - 86400
        ended = [length for end, length in self.sessions if ws <= end <= now_mono]
        if not ended:
            return {"complete": 0, "last_s": None, "min_s": None, "median_s": None, "max_s": None}
        return {
            "complete": len(ended),
            "last_s": _r1(ended[-1]),
            "min_s": _r1(min(ended)),
            "median_s": _r1(statistics.median(ended)),
            "max_s": _r1(max(ended)),
        }

    def state(self, link_down_for_s: float | None, grace_s: float) -> tuple[str, str | None]:
        """Stale rule, in order: never_seen; API link down >= grace (grace <= 0: at once);
        link up but nothing since the reconnect; otherwise last_known_state."""
        if self.last_known_state is None:
            return "unknown", "never_seen"
        if link_down_for_s is not None and (grace_s <= 0 or link_down_for_s >= grace_s):
            return "stale", "api_mqtt_link_down"
        if link_down_for_s is None and not self.seen_since_connect:
            return "stale", "not_seen_since_reconnect"
        return self.last_known_state, None

    def snapshot(
        self,
        now_mono: float,
        now_wall: float,
        link_down_for_s: float | None,
        grace_s: float,
        tz: tzinfo | None,
        *,
        last_live_wall: float | None = None,
    ) -> dict[str, object]:
        self._prune(now_mono)
        state, reason = self.state(link_down_for_s, grace_s)
        windows: dict[str, dict[str, object]] = {}
        for name, ws in WINDOWS:
            windows[name] = self._window(now_mono, ws)
        windows["24h"]["sessions"] = self._sessions_24h(now_mono)
        disc_24h = sum(
            1 for mono, _w, kind in self.ring if kind == API_DOWN and now_mono - 86400 <= mono <= now_mono
        )
        since_s = None if self.since_mono is None else _r1(max(0.0, now_mono - self.since_mono))
        return {
            "schema_version": SCHEMA_VERSION,
            "topic": TOPIC,
            "as_of": _iso(now_wall, tz),
            "as_of_t": round(float(now_wall), 3),
            "state": state,
            "stale_reason": reason,
            "last_known_state": self.last_known_state,
            "since": _iso(self.since_wall, tz),
            "since_t": None if self.since_wall is None else round(self.since_wall, 3),
            "since_s": since_s,
            "observed_since": _iso(self.observed_since_wall, tz),
            "observed_since_t": None
            if self.observed_since_wall is None
            else round(self.observed_since_wall, 3),
            "last_live_message_at": _iso(last_live_wall, tz),
            "last_live_message_at_t": None if last_live_wall is None else round(float(last_live_wall), 3),
            "counter": {
                "boot_t": round(self.start_wall, 3),
                "start": _iso(self.start_wall, tz),
                "uptime_s": _r1(max(0.0, now_mono - self.start_mono)),
                "first_status_at": _iso(self.first_status_wall, tz),
                "memory_only": True,
                "reset_on_restart": True,
            },
            "windows": windows,
            "totals": {
                "online_to_offline": self.online_to_offline,
                "offline_to_online": self.offline_to_online,
                "repeat_online": self.repeat_online,
                "repeat_offline": self.repeat_offline,
                "baseline_messages": self.baseline_messages,
                "changed_across_api_gap": self.changed_across_api_gap,
                "rejected_payloads": self.rejected_payloads,
            },
            "api_mqtt": {
                "link": "up" if link_down_for_s is None else "down",
                "down_for_s": None if link_down_for_s is None else _r1(link_down_for_s),
                "grace_s": float(grace_s),
                "disconnects_total": self.disconnects_total,
                "disconnects_24h": disc_24h,
            },
            "ring": {
                "cap": self.cap,
                "kept": len(self.ring),
                "truncated_24h": bool(
                    self._cap_dropped_mono is not None and self._cap_dropped_mono >= now_mono - 86400
                ),
            },
        }
