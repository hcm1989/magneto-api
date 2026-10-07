"""MQTT subscriber that caches Mystique power_w/V/A/Hz/Wh + Sabretooth status/DHT + Sentinel hello + d1–d9/kb/k1–k9/id1 + Apocalypse status.

v0.54: also tracks the API's own MQTT link state (monotonic), see link_down_for_s().
v0.70: capped in-memory HEALTH event log (link / leaf stale / device online|offline).
"""
from __future__ import annotations

import asyncio
from collections import deque
import logging
import math
import os
import time

import aiomqtt

log = logging.getLogger("magneto_api.mqtt")

POWER_TOPIC = "qe/asteroid-m/mystique/power_w"
VOLTAGE_TOPIC = "qe/asteroid-m/mystique/voltage_v"
CURRENT_TOPIC = "qe/asteroid-m/mystique/current_a"
FREQUENCY_TOPIC = "qe/asteroid-m/mystique/frequency_hz"
ENERGY_TOPIC = "qe/asteroid-m/mystique/energy_wh"
STATUS_TOPIC = "qe/asteroid-m/sabretooth/status"
DHT_TEMP_TOPIC = "qe/asteroid-m/sabretooth/dht/temperature"
DHT_HUM_TOPIC = "qe/asteroid-m/sabretooth/dht/humidity"
SENTINEL_DOOR_TOPIC = "qe/asteroid-m/sabretooth/sentinel/door"
SENTINEL_MANUAL_TOPIC = "qe/asteroid-m/sabretooth/sentinel/manual"
SENTINEL_AUTO_TOPIC = "qe/asteroid-m/sabretooth/sentinel/auto"
SENTINEL_CMD_230V_TOPIC = "qe/asteroid-m/sabretooth/sentinel/cmd-230v"
APOCALYPSE_STATUS_TOPIC = "qe/apocalypse/status"
# v0.29: Sentinel d1–d4 (frozen @ asteroid-m@44702c4; ON|OFF, retain, QoS 1)
SENTINEL_D1_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d1"
SENTINEL_D2_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d2"
SENTINEL_D3_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d3"
SENTINEL_D4_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d4"
# v0.32: Sentinel d5–d7 + kb (frozen @ asteroid-m@44702c4; ON|OFF, retain, QoS 1;
#        sabretooth@56c4e62 chip A P05/P06/P07/P04, untouched by the silk remap)
SENTINEL_D5_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d5"
SENTINEL_D6_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d6"
SENTINEL_D7_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d7"
SENTINEL_KB_TOPIC = "qe/asteroid-m/sabretooth/sentinel/kb"
# v0.35: Sentinel d8/d9 (frozen @ asteroid-m@44702c4; ON|OFF, retain, QoS 1;
#        PCF8575 chip A P17 = A15 = d8, P16 = A14 = d9 after sabretooth#11 ac73420)
SENTINEL_D8_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d8"
SENTINEL_D9_TOPIC = "qe/asteroid-m/sabretooth/sentinel/d9"
# v0.38: Sentinel k1–k4 (frozen @ asteroid-m@44702c4; ON|OFF, retain, QoS 1;
#        PCF8575 chip A P15/P14/P13/P12 = A13/A12/A11/A10 after sabretooth#11 ac73420)
SENTINEL_K1_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k1"
SENTINEL_K2_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k2"
SENTINEL_K3_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k3"
SENTINEL_K4_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k4"
# v0.41: Sentinel k5–k9 + id1 (frozen @ asteroid-m@44702c4 L112 / L113; ON|OFF, retain, QoS 1;
#        chip A P11 = A9 = k5, P10 = A8 = k6; chip B P18 = B0 = k7, P19 = B1 = k8,
#        P20 = B2 = k9, P25 = B7 = id1 after sabretooth#11 ac73420)
SENTINEL_K5_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k5"
SENTINEL_K6_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k6"
SENTINEL_K7_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k7"
SENTINEL_K8_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k8"
SENTINEL_K9_TOPIC = "qe/asteroid-m/sabretooth/sentinel/k9"
SENTINEL_ID1_TOPIC = "qe/asteroid-m/sabretooth/sentinel/id1"

TOPICS = (
    POWER_TOPIC,
    STATUS_TOPIC,
    DHT_TEMP_TOPIC,
    DHT_HUM_TOPIC,
    SENTINEL_DOOR_TOPIC,
    SENTINEL_MANUAL_TOPIC,
    SENTINEL_AUTO_TOPIC,
    SENTINEL_CMD_230V_TOPIC,
    APOCALYPSE_STATUS_TOPIC,
    VOLTAGE_TOPIC,
    CURRENT_TOPIC,
    FREQUENCY_TOPIC,
    ENERGY_TOPIC,
    SENTINEL_D1_TOPIC,
    SENTINEL_D2_TOPIC,
    SENTINEL_D3_TOPIC,
    SENTINEL_D4_TOPIC,
    SENTINEL_D5_TOPIC,
    SENTINEL_D6_TOPIC,
    SENTINEL_D7_TOPIC,
    SENTINEL_KB_TOPIC,
    SENTINEL_D8_TOPIC,
    SENTINEL_D9_TOPIC,
    SENTINEL_K1_TOPIC,
    SENTINEL_K2_TOPIC,
    SENTINEL_K3_TOPIC,
    SENTINEL_K4_TOPIC,
    SENTINEL_K5_TOPIC,
    SENTINEL_K6_TOPIC,
    SENTINEL_K7_TOPIC,
    SENTINEL_K8_TOPIC,
    SENTINEL_K9_TOPIC,
    SENTINEL_ID1_TOPIC,
)

_last_power_w: float | None = None
# v0.69: bounded live power_w history (wall-clock t, watts); maxlen=720 ≈ 2 h @ ~10 s
POWER_HISTORY_MAXLEN = 720
POWER_HISTORY_WINDOW_S = 3600.0
_power_history: deque[tuple[float, float]] = deque(maxlen=POWER_HISTORY_MAXLEN)
_last_status: str | None = None
_last_temperature_c: float | None = None
_last_humidity_pct: float | None = None
_last_sentinel_door: str | None = None
_last_sentinel_manual: str | None = None
_last_sentinel_auto: str | None = None
_last_sentinel_cmd_230v: str | None = None
_last_apocalypse_status: str | None = None
_last_voltage_v: float | None = None
_last_current_a: float | None = None
_last_frequency_hz: float | None = None
_last_energy_wh: float | None = None
_last_sentinel_d1: str | None = None
_last_sentinel_d2: str | None = None
_last_sentinel_d3: str | None = None
_last_sentinel_d4: str | None = None
_last_sentinel_d5: str | None = None
_last_sentinel_d6: str | None = None
_last_sentinel_d7: str | None = None
_last_sentinel_kb: str | None = None
_last_sentinel_d8: str | None = None
_last_sentinel_d9: str | None = None
_last_sentinel_k1: str | None = None
_last_sentinel_k2: str | None = None
_last_sentinel_k3: str | None = None
_last_sentinel_k4: str | None = None
_last_sentinel_k5: str | None = None
_last_sentinel_k6: str | None = None
_last_sentinel_k7: str | None = None
_last_sentinel_k8: str | None = None
_last_sentinel_k9: str | None = None
_last_sentinel_id1: str | None = None
_lock = asyncio.Lock()
# v0.50: monotonic time of the last *live* (retain=0) valid payload per topic.
# Retained-on-subscribe deliveries (retain=1) carry no timestamp, so they never stamp:
# after an API (re)start or reconnect the age stays unknown until the next live publish.
_clock = time.monotonic
_live_at: dict[str, float] = {}
DEFAULT_STALE_TTL_S = 30.0


def stale_ttl_s() -> float:
    """MAGNETO_STALE_TTL_S in seconds (default 30); <= 0 disables; invalid or non-finite -> 30."""
    raw = os.environ.get("MAGNETO_STALE_TTL_S", "").strip()
    if not raw:
        return DEFAULT_STALE_TTL_S
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_STALE_TTL_S
    if not math.isfinite(value):
        return DEFAULT_STALE_TTL_S
    return value


def live_age_s(*topics: str) -> float | None:
    """Oldest age (s) across topics since their last live payload; None if any was never seen live."""
    now = _clock()
    ages = [now - _live_at[t] for t in topics if t in _live_at]
    if len(ages) != len(topics):
        return None
    return max(ages)


# v0.54: the API's own MQTT link. None = up (CONNACK + all SUBACKs done). Otherwise the monotonic
# time the worker's session ended (or the process started, before the first connect). Failed
# reconnects keep the first-failure time; only a full connect + subscribe clears it.
DEFAULT_LINK_GRACE_S = 15.0
_link_down_since: float | None = _clock()


def link_grace_s() -> float:
    """MAGNETO_LINK_GRACE_S in seconds (default 15); <= 0 disables; invalid or non-finite -> 15."""
    raw = os.environ.get("MAGNETO_LINK_GRACE_S", "").strip()
    if not raw:
        return DEFAULT_LINK_GRACE_S
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_LINK_GRACE_S
    if not math.isfinite(value):
        return DEFAULT_LINK_GRACE_S
    return value


def link_down_for_s() -> float | None:
    """Seconds the MQTT link has been down; None while up."""
    since = _link_down_since
    if since is None:
        return None
    return max(0.0, _clock() - since)


# v0.70 — black-box event timeline (HEALTH transitions only; maxlen 200; newest via snapshot)
EVENTS_MAXLEN = 200
DEVICE_DEBOUNCE_S = 10.0
EVENTS_TICK_S = 5.0
_boot_t: float = time.time()
_events: deque[dict[str, object]] = deque(maxlen=EVENTS_MAXLEN)
_event_last_state: dict[str, str] = {}  # key -> last *logged* state (dedupe)
# MQTT link event state
_link_down_wall: float | None = None  # wall time when link first went down
_mqtt_down_logged: bool = False  # True after grace fires a 'down' event
_mqtt_down_event_t: float | None = None
# Leaf stale/fresh: keys power_w, voltage_v, current_a, frequency_hz, energy_wh, dht
_LEAF_KEYS: tuple[str, ...] = (
    "power_w",
    "voltage_v",
    "current_a",
    "frequency_hz",
    "energy_wh",
    "dht",
)
_leaf_logged_stale: dict[str, bool] = {k: False for k in _LEAF_KEYS}
_leaf_stale_since_wall: dict[str, float | None] = {k: None for k in _LEAF_KEYS}
_leaf_stale_suppressed: dict[str, bool] = {k: False for k in _LEAF_KEYS}
# After link-up, TTL clock restarts at this monotonic anchor (None = use _live_at only)
_leaf_ttl_anchor_mono: dict[str, float | None] = {k: None for k in _LEAF_KEYS}
# Device debounce (sabretooth / apocalypse)
_device_baseline: dict[str, str | None] = {"sabretooth": None, "apocalypse": None}
_device_pending: dict[str, dict[str, object] | None] = {"sabretooth": None, "apocalypse": None}
_device_pending_tasks: dict[str, asyncio.Task | None] = {"sabretooth": None, "apocalypse": None}
# Per-key: True after the first status message since the last link-up / (re)subscribe.
# Reset in _mark_link_up so a retained offline LWT replay (even if retain=0 on some brokers)
# silently refreshes the baseline instead of being treated as a live flip.
_device_seen_since_connect: dict[str, bool] = {"sabretooth": False, "apocalypse": False}


def _leaf_topics(key: str) -> tuple[str, ...]:
    if key == "power_w":
        return (POWER_TOPIC,)
    if key == "voltage_v":
        return (VOLTAGE_TOPIC,)
    if key == "current_a":
        return (CURRENT_TOPIC,)
    if key == "frequency_hz":
        return (FREQUENCY_TOPIC,)
    if key == "energy_wh":
        return (ENERGY_TOPIC,)
    if key == "dht":
        return (DHT_TEMP_TOPIC, DHT_HUM_TOPIC)
    return ()


def _topic_to_leaf(topic: str) -> str | None:
    if topic == POWER_TOPIC:
        return "power_w"
    if topic == VOLTAGE_TOPIC:
        return "voltage_v"
    if topic == CURRENT_TOPIC:
        return "current_a"
    if topic == FREQUENCY_TOPIC:
        return "frequency_hz"
    if topic == ENERGY_TOPIC:
        return "energy_wh"
    if topic in (DHT_TEMP_TOPIC, DHT_HUM_TOPIC):
        return "dht"
    return None


def _append_event(key: str, state: str, t: float | None = None, dur_s: int | None = None) -> None:
    """Append if state differs from last logged for key (dedupe)."""
    if _event_last_state.get(key) == state:
        return
    _event_last_state[key] = state
    ev: dict[str, object] = {"t": float(t if t is not None else time.time()), "key": key, "state": state}
    if dur_s is not None:
        ev["dur_s"] = int(dur_s)
    _events.append(ev)
    log.info("event %s %s%s", key, state, f" dur_s={dur_s}" if dur_s is not None else "")


async def get_events_snapshot(limit: int = 200) -> tuple[float, list[dict[str, object]]]:
    """Return (boot_t, events newest-first) under _lock."""
    n = max(1, min(int(limit), EVENTS_MAXLEN))
    async with _lock:
        items = list(_events)
    items.reverse()  # newest first
    return _boot_t, items[:n]


def _mark_link_up() -> None:
    global _link_down_since, _link_down_wall, _mqtt_down_logged, _mqtt_down_event_t
    up_t = time.time()
    up_mono = _clock()
    # Log 'up' only if a 'down' was logged (boot first-connect skips; flaps < grace skip)
    if _mqtt_down_logged and _mqtt_down_event_t is not None:
        dur = max(0, int(round(up_t - _mqtt_down_event_t)))
        _append_event("mqtt", "up", t=up_t, dur_s=dur)
    _mqtt_down_logged = False
    _mqtt_down_event_t = None
    _link_down_since = None
    _link_down_wall = None
    # Next status message per device key (retained replay or first live) = silent baseline
    for dkey in ("sabretooth", "apocalypse"):
        _device_seen_since_connect[dkey] = False
    # Restart leaf TTL clocks at up; suppressed stales do not get a 'fresh'
    for key in _LEAF_KEYS:
        if _leaf_stale_suppressed[key]:
            # Was going stale during outage — drop suppressed flag; no fresh; restart clock
            _leaf_stale_suppressed[key] = False
            _leaf_logged_stale[key] = False
            _leaf_stale_since_wall[key] = None
            _leaf_ttl_anchor_mono[key] = up_mono
        elif _leaf_logged_stale[key]:
            # Already logged stale before the cut — keep state; wait for live → fresh
            _leaf_ttl_anchor_mono[key] = None
        else:
            # Healthy before cut: restart TTL so 'Mystique dead but broker back' is caught
            _leaf_ttl_anchor_mono[key] = up_mono


def _mark_link_down() -> None:
    global _link_down_since, _link_down_wall
    if _link_down_since is None:
        _link_down_since = _clock()
        _link_down_wall = time.time()
    # Cancel pending device debounces — link cut should not emit device flaps
    for key in ("sabretooth", "apocalypse"):
        task = _device_pending_tasks.get(key)
        if task is not None and not task.done():
            task.cancel()
        _device_pending_tasks[key] = None
        _device_pending[key] = None


def _link_is_down() -> bool:
    return _link_down_since is not None


def _check_mqtt_grace() -> None:
    """Log mqtt 'down' once the link has been down ≥ grace (t = down-since wall)."""
    global _mqtt_down_logged, _mqtt_down_event_t
    if _mqtt_down_logged:
        return
    grace = link_grace_s()
    if grace <= 0:
        return
    since = _link_down_since
    wall = _link_down_wall
    if since is None or wall is None:
        return
    if _clock() - since >= grace:
        _mqtt_down_logged = True
        _mqtt_down_event_t = wall
        _append_event("mqtt", "down", t=wall)


def _leaf_has_been_live(key: str) -> bool:
    topics = _leaf_topics(key)
    return bool(topics) and all(t in _live_at for t in topics)


def _leaf_age_mono(key: str) -> float | None:
    """Seconds since the freshness clock for this leaf (None if never fully live).

    Uses the oldest live stamp across the leaf's topics (same idea as live_age_s).
    After a link-up TTL restart, if no live message has arrived since the anchor,
    age is measured from the anchor (catches 'device dead, broker back').
    """
    topics = _leaf_topics(key)
    if not topics or not all(t in _live_at for t in topics):
        return None
    now = _clock()
    oldest_live = min(_live_at[t] for t in topics)
    anchor = _leaf_ttl_anchor_mono.get(key)
    if anchor is not None and oldest_live < anchor:
        return now - anchor
    return now - oldest_live


def _on_leaf_live(key: str) -> None:
    """Called when a leaf topic gets a live (non-retained) stamp. May log 'fresh'."""
    if _link_is_down():
        return  # suppress during link-down (incl. grace)
    if _leaf_stale_suppressed[key]:
        return  # suppressed stale → no fresh on recovery
    if _leaf_logged_stale[key]:
        # Need all topics live for dht
        if not _leaf_has_been_live(key):
            return
        since = _leaf_stale_since_wall.get(key)
        now = time.time()
        dur = int(round(now - since)) if since is not None else 0
        _append_event(key, "fresh", t=now, dur_s=max(0, dur))
        _leaf_logged_stale[key] = False
        _leaf_stale_since_wall[key] = None
        _leaf_ttl_anchor_mono[key] = None


def _check_leaf_stale() -> None:
    """Background: log 'stale' when live age > TTL; suppress while link down."""
    ttl = stale_ttl_s()
    if ttl <= 0:
        return
    if _link_is_down():
        # Suppress: mark leaves that *would* be stale so they get no 'fresh' later
        for key in _LEAF_KEYS:
            if _leaf_logged_stale[key] or _leaf_stale_suppressed[key]:
                continue
            if not _leaf_has_been_live(key):
                continue
            age = _leaf_age_mono(key)
            if age is not None and age > ttl:
                _leaf_stale_suppressed[key] = True
        return
    now_wall = time.time()
    for key in _LEAF_KEYS:
        if _leaf_logged_stale[key]:
            continue
        if not _leaf_has_been_live(key):
            continue
        age = _leaf_age_mono(key)
        if age is not None and age > ttl:
            _leaf_logged_stale[key] = True
            _leaf_stale_since_wall[key] = now_wall
            _leaf_ttl_anchor_mono[key] = None
            _append_event(key, "stale", t=now_wall)


def _note_device_status(key: str, value: str, *, live: bool) -> None:
    """Track sabretooth/apocalypse online|offline for the event log.

    Silent baseline update (no event, clear pending debounce) when:
      (a) message.retain is True (classic subscription replay), or
      (b) this is the first message for the key since the last link-up / (re)subscribe
          — covers brokers that deliver retained payloads with retain=0 to a subscriber.
    Later live changes use the 10 s flip debounce; link-down still suppresses.
    """
    if value not in ("online", "offline"):
        return
    silent = (not live) or (not _device_seen_since_connect.get(key, False))
    if silent:
        # Refresh baseline to the true retained/current state; log nothing
        _device_baseline[key] = value
        _device_seen_since_connect[key] = True
        task = _device_pending_tasks.get(key)
        if task is not None and not task.done():
            task.cancel()
        _device_pending_tasks[key] = None
        _device_pending[key] = None
        return
    if _link_is_down():
        return
    baseline = _device_baseline[key]
    pending = _device_pending[key]
    if pending is not None and pending.get("state") == value:
        return  # same as pending
    if pending is not None and pending.get("state") != value:
        # Reverse within debounce window → drop the pair (neither logged)
        task = _device_pending_tasks.get(key)
        if task is not None and not task.done():
            task.cancel()
        _device_pending_tasks[key] = None
        _device_pending[key] = None
        return
    if baseline == value and pending is None:
        return  # no change vs confirmed
    # Start debounce
    t0 = time.time()
    _device_pending[key] = {"state": value, "t": t0}

    async def _commit() -> None:
        try:
            await asyncio.sleep(DEVICE_DEBOUNCE_S)
        except asyncio.CancelledError:
            return
        pend = _device_pending.get(key)
        if pend is None or pend.get("state") != value:
            return
        _device_baseline[key] = value
        _device_pending[key] = None
        _device_pending_tasks[key] = None
        _append_event(key, value, t=float(pend["t"]))  # t = first flip time

    # Cancel prior task if any
    old = _device_pending_tasks.get(key)
    if old is not None and not old.done():
        old.cancel()
    try:
        loop = asyncio.get_running_loop()
        _device_pending_tasks[key] = loop.create_task(_commit(), name=f"dev-debounce-{key}")
    except RuntimeError:
        # No running loop (shouldn't happen in worker) — commit immediately
        _device_baseline[key] = value
        _device_pending[key] = None
        _append_event(key, value, t=t0)



async def events_worker(stop: asyncio.Event) -> None:
    """v0.70: every 5 s — mqtt grace down + leaf stale checks."""
    while not stop.is_set():
        try:
            async with _lock:
                _check_mqtt_grace()
                _check_leaf_stale()
            try:
                await asyncio.wait_for(stop.wait(), timeout=EVENTS_TICK_S)
            except asyncio.TimeoutError:
                pass
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.warning("events_worker error: %s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=EVENTS_TICK_S)
            except asyncio.TimeoutError:
                pass


def get_last_power_w() -> float | None:
    return _last_power_w


def get_last_sabretooth_status() -> str | None:
    return _last_status


def get_last_dht() -> tuple[float | None, float | None]:
    return _last_temperature_c, _last_humidity_pct


def get_last_sentinel_door() -> str | None:
    return _last_sentinel_door


def get_last_sentinel_manual() -> str | None:
    return _last_sentinel_manual


def get_last_sentinel_auto() -> str | None:
    return _last_sentinel_auto


def get_last_sentinel_cmd_230v() -> str | None:
    return _last_sentinel_cmd_230v


def get_last_apocalypse_status() -> str | None:
    return _last_apocalypse_status


def get_last_voltage_v() -> float | None:
    return _last_voltage_v


def get_last_current_a() -> float | None:
    return _last_current_a


def get_last_frequency_hz() -> float | None:
    return _last_frequency_hz


def get_last_energy_wh() -> float | None:
    return _last_energy_wh


def get_last_sentinel_d1() -> str | None:
    return _last_sentinel_d1


def get_last_sentinel_d2() -> str | None:
    return _last_sentinel_d2


def get_last_sentinel_d3() -> str | None:
    return _last_sentinel_d3


def get_last_sentinel_d4() -> str | None:
    return _last_sentinel_d4


def get_last_sentinel_d5() -> str | None:
    return _last_sentinel_d5


def get_last_sentinel_d6() -> str | None:
    return _last_sentinel_d6


def get_last_sentinel_d7() -> str | None:
    return _last_sentinel_d7


def get_last_sentinel_kb() -> str | None:
    return _last_sentinel_kb


def get_last_sentinel_k1() -> str | None:
    return _last_sentinel_k1


def get_last_sentinel_k2() -> str | None:
    return _last_sentinel_k2


def get_last_sentinel_k3() -> str | None:
    return _last_sentinel_k3


def get_last_sentinel_k4() -> str | None:
    return _last_sentinel_k4


def get_last_sentinel_k5() -> str | None:
    return _last_sentinel_k5


def get_last_sentinel_k6() -> str | None:
    return _last_sentinel_k6


def get_last_sentinel_k7() -> str | None:
    return _last_sentinel_k7


def get_last_sentinel_k8() -> str | None:
    return _last_sentinel_k8


def get_last_sentinel_k9() -> str | None:
    return _last_sentinel_k9


def get_last_sentinel_id1() -> str | None:
    return _last_sentinel_id1


def get_last_sentinel_d8() -> str | None:
    return _last_sentinel_d8


def get_last_sentinel_d9() -> str | None:
    return _last_sentinel_d9


async def _set_power(value: float, *, live: bool = False) -> None:
    """Cache last power_w; when live=True append (time.time(), w) to the ring buffer."""
    global _last_power_w
    async with _lock:
        _last_power_w = value
        if live:
            _power_history.append((time.time(), value))


async def get_power_history_snapshot() -> list[tuple[float, float]]:
    """Prune and return history under _lock (oldest first)."""
    now = time.time()
    cutoff = now - POWER_HISTORY_WINDOW_S
    async with _lock:
        while _power_history and _power_history[0][0] < cutoff:
            _power_history.popleft()
        return list(_power_history)


async def _set_status(value: str) -> None:
    global _last_status
    async with _lock:
        _last_status = value


async def _set_temperature(value: float) -> None:
    global _last_temperature_c
    async with _lock:
        _last_temperature_c = value


async def _set_humidity(value: float) -> None:
    global _last_humidity_pct
    async with _lock:
        _last_humidity_pct = value


async def _set_sentinel_door(value: str) -> None:
    global _last_sentinel_door
    async with _lock:
        _last_sentinel_door = value


async def _set_sentinel_manual(value: str) -> None:
    global _last_sentinel_manual
    async with _lock:
        _last_sentinel_manual = value


async def _set_sentinel_auto(value: str) -> None:
    global _last_sentinel_auto
    async with _lock:
        _last_sentinel_auto = value


async def _set_sentinel_cmd_230v(value: str) -> None:
    global _last_sentinel_cmd_230v
    async with _lock:
        _last_sentinel_cmd_230v = value


async def _set_apocalypse_status(value: str) -> None:
    global _last_apocalypse_status
    async with _lock:
        _last_apocalypse_status = value


async def _set_voltage(value: float) -> None:
    global _last_voltage_v
    async with _lock:
        _last_voltage_v = value


async def _set_current(value: float) -> None:
    global _last_current_a
    async with _lock:
        _last_current_a = value


async def _set_frequency(value: float) -> None:
    global _last_frequency_hz
    async with _lock:
        _last_frequency_hz = value


async def _set_energy(value: float) -> None:
    global _last_energy_wh
    async with _lock:
        _last_energy_wh = value


async def _set_sentinel_d1(value: str) -> None:
    global _last_sentinel_d1
    async with _lock:
        _last_sentinel_d1 = value


async def _set_sentinel_d2(value: str) -> None:
    global _last_sentinel_d2
    async with _lock:
        _last_sentinel_d2 = value


async def _set_sentinel_d3(value: str) -> None:
    global _last_sentinel_d3
    async with _lock:
        _last_sentinel_d3 = value


async def _set_sentinel_d4(value: str) -> None:
    global _last_sentinel_d4
    async with _lock:
        _last_sentinel_d4 = value


async def _set_sentinel_d5(value: str) -> None:
    global _last_sentinel_d5
    async with _lock:
        _last_sentinel_d5 = value


async def _set_sentinel_d6(value: str) -> None:
    global _last_sentinel_d6
    async with _lock:
        _last_sentinel_d6 = value


async def _set_sentinel_d7(value: str) -> None:
    global _last_sentinel_d7
    async with _lock:
        _last_sentinel_d7 = value


async def _set_sentinel_kb(value: str) -> None:
    global _last_sentinel_kb
    async with _lock:
        _last_sentinel_kb = value


async def _set_sentinel_k1(value: str) -> None:
    global _last_sentinel_k1
    async with _lock:
        _last_sentinel_k1 = value


async def _set_sentinel_k2(value: str) -> None:
    global _last_sentinel_k2
    async with _lock:
        _last_sentinel_k2 = value


async def _set_sentinel_k3(value: str) -> None:
    global _last_sentinel_k3
    async with _lock:
        _last_sentinel_k3 = value


async def _set_sentinel_k4(value: str) -> None:
    global _last_sentinel_k4
    async with _lock:
        _last_sentinel_k4 = value


async def _set_sentinel_k5(value: str) -> None:
    global _last_sentinel_k5
    async with _lock:
        _last_sentinel_k5 = value


async def _set_sentinel_k6(value: str) -> None:
    global _last_sentinel_k6
    async with _lock:
        _last_sentinel_k6 = value


async def _set_sentinel_k7(value: str) -> None:
    global _last_sentinel_k7
    async with _lock:
        _last_sentinel_k7 = value


async def _set_sentinel_k8(value: str) -> None:
    global _last_sentinel_k8
    async with _lock:
        _last_sentinel_k8 = value


async def _set_sentinel_k9(value: str) -> None:
    global _last_sentinel_k9
    async with _lock:
        _last_sentinel_k9 = value


async def _set_sentinel_id1(value: str) -> None:
    global _last_sentinel_id1
    async with _lock:
        _last_sentinel_id1 = value


async def _set_sentinel_d8(value: str) -> None:
    global _last_sentinel_d8
    async with _lock:
        _last_sentinel_d8 = value


async def _set_sentinel_d9(value: str) -> None:
    global _last_sentinel_d9
    async with _lock:
        _last_sentinel_d9 = value


async def mqtt_worker(stop: asyncio.Event) -> None:
    """Reconnect loop: subscribe and cache retained + live payloads."""
    host = os.environ.get("MQTT_HOST", "127.0.0.1")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    username = os.environ.get("MQTT_USER") or None
    password = os.environ.get("MQTT_PASSWORD") or None

    while not stop.is_set():
        try:
            log.info("MQTT connecting %s:%s topics=%s", host, port, TOPICS)
            async with aiomqtt.Client(
                hostname=host,
                port=port,
                username=username,
                password=password,
                keepalive=10,
            ) as client:
                for topic in TOPICS:
                    await client.subscribe(topic, qos=1)
                _mark_link_up()  # v0.54: CONNACK + every SUBACK done
                log.info("MQTT link up (%d topics subscribed)", len(TOPICS))
                async for message in client.messages:
                    if stop.is_set():
                        break
                    raw = message.payload.decode("utf-8", errors="replace").strip()
                    topic = str(message.topic)
                    if topic == POWER_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric power_w payload: %r", raw)
                            continue
                        # v0.69: ring buffer only on live (retain=0), same rule as _live_at
                        await _set_power(value, live=not message.retain)
                        log.debug("cached power_w=%s live=%s", value, not message.retain)
                    elif topic == STATUS_TOPIC:
                        if raw not in ("online", "offline"):
                            log.warning("ignore bad sabretooth status payload: %r", raw)
                            continue
                        await _set_status(raw)
                        _note_device_status("sabretooth", raw, live=not message.retain)
                        log.debug("cached sabretooth status=%s", raw)
                    elif topic == DHT_TEMP_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric dht temperature: %r", raw)
                            continue
                        await _set_temperature(value)
                        log.debug("cached dht temperature_c=%s", value)
                    elif topic == DHT_HUM_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric dht humidity: %r", raw)
                            continue
                        await _set_humidity(value)
                        log.debug("cached dht humidity_pct=%s", value)
                    elif topic == SENTINEL_DOOR_TOPIC:
                        if raw not in ("OPEN", "CLOSED"):
                            log.warning("ignore bad sentinel door payload: %r", raw)
                            continue
                        await _set_sentinel_door(raw)
                        log.debug("cached sentinel door=%s", raw)
                    elif topic == SENTINEL_MANUAL_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel manual payload: %r", raw)
                            continue
                        await _set_sentinel_manual(raw)
                        log.debug("cached sentinel manual=%s", raw)
                    elif topic == SENTINEL_AUTO_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel auto payload: %r", raw)
                            continue
                        await _set_sentinel_auto(raw)
                        log.debug("cached sentinel auto=%s", raw)
                    elif topic == SENTINEL_CMD_230V_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel cmd-230v payload: %r", raw)
                            continue
                        await _set_sentinel_cmd_230v(raw)
                        log.debug("cached sentinel cmd_230v=%s", raw)
                    elif topic == APOCALYPSE_STATUS_TOPIC:
                        if raw not in ("online", "offline"):
                            log.warning("ignore bad apocalypse status payload: %r", raw)
                            continue
                        await _set_apocalypse_status(raw)
                        _note_device_status("apocalypse", raw, live=not message.retain)
                        log.debug("cached apocalypse status=%s", raw)
                    elif topic == VOLTAGE_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric voltage_v payload: %r", raw)
                            continue
                        await _set_voltage(value)
                        log.debug("cached voltage_v=%s", value)
                    elif topic == CURRENT_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric current_a payload: %r", raw)
                            continue
                        await _set_current(value)
                        log.debug("cached current_a=%s", value)
                    elif topic == FREQUENCY_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric frequency_hz payload: %r", raw)
                            continue
                        await _set_frequency(value)
                        log.debug("cached frequency_hz=%s", value)
                    elif topic == ENERGY_TOPIC:
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric energy_wh payload: %r", raw)
                            continue
                        await _set_energy(value)
                        log.debug("cached energy_wh=%s", value)
                    elif topic == SENTINEL_D1_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d1 payload: %r", raw)
                            continue
                        await _set_sentinel_d1(raw)
                        log.debug("cached sentinel d1=%s", raw)
                    elif topic == SENTINEL_D2_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d2 payload: %r", raw)
                            continue
                        await _set_sentinel_d2(raw)
                        log.debug("cached sentinel d2=%s", raw)
                    elif topic == SENTINEL_D3_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d3 payload: %r", raw)
                            continue
                        await _set_sentinel_d3(raw)
                        log.debug("cached sentinel d3=%s", raw)
                    elif topic == SENTINEL_D4_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d4 payload: %r", raw)
                            continue
                        await _set_sentinel_d4(raw)
                        log.debug("cached sentinel d4=%s", raw)
                    elif topic == SENTINEL_D5_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d5 payload: %r", raw)
                            continue
                        await _set_sentinel_d5(raw)
                        log.debug("cached sentinel d5=%s", raw)
                    elif topic == SENTINEL_D6_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d6 payload: %r", raw)
                            continue
                        await _set_sentinel_d6(raw)
                        log.debug("cached sentinel d6=%s", raw)
                    elif topic == SENTINEL_D7_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d7 payload: %r", raw)
                            continue
                        await _set_sentinel_d7(raw)
                        log.debug("cached sentinel d7=%s", raw)
                    elif topic == SENTINEL_D8_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d8 payload: %r", raw)
                            continue
                        await _set_sentinel_d8(raw)
                        log.debug("cached sentinel d8=%s", raw)
                    elif topic == SENTINEL_D9_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel d9 payload: %r", raw)
                            continue
                        await _set_sentinel_d9(raw)
                        log.debug("cached sentinel d9=%s", raw)
                    elif topic == SENTINEL_KB_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel kb payload: %r", raw)
                            continue
                        await _set_sentinel_kb(raw)
                        log.debug("cached sentinel kb=%s", raw)
                    elif topic == SENTINEL_K1_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k1 payload: %r", raw)
                            continue
                        await _set_sentinel_k1(raw)
                        log.debug("cached sentinel k1=%s", raw)
                    elif topic == SENTINEL_K2_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k2 payload: %r", raw)
                            continue
                        await _set_sentinel_k2(raw)
                        log.debug("cached sentinel k2=%s", raw)
                    elif topic == SENTINEL_K3_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k3 payload: %r", raw)
                            continue
                        await _set_sentinel_k3(raw)
                        log.debug("cached sentinel k3=%s", raw)
                    elif topic == SENTINEL_K4_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k4 payload: %r", raw)
                            continue
                        await _set_sentinel_k4(raw)
                        log.debug("cached sentinel k4=%s", raw)
                    elif topic == SENTINEL_K5_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k5 payload: %r", raw)
                            continue
                        await _set_sentinel_k5(raw)
                        log.debug("cached sentinel k5=%s", raw)
                    elif topic == SENTINEL_K6_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k6 payload: %r", raw)
                            continue
                        await _set_sentinel_k6(raw)
                        log.debug("cached sentinel k6=%s", raw)
                    elif topic == SENTINEL_K7_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k7 payload: %r", raw)
                            continue
                        await _set_sentinel_k7(raw)
                        log.debug("cached sentinel k7=%s", raw)
                    elif topic == SENTINEL_K8_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k8 payload: %r", raw)
                            continue
                        await _set_sentinel_k8(raw)
                        log.debug("cached sentinel k8=%s", raw)
                    elif topic == SENTINEL_K9_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel k9 payload: %r", raw)
                            continue
                        await _set_sentinel_k9(raw)
                        log.debug("cached sentinel k9=%s", raw)
                    elif topic == SENTINEL_ID1_TOPIC:
                        if raw not in ("ON", "OFF"):
                            log.warning("ignore bad sentinel id1 payload: %r", raw)
                            continue
                        await _set_sentinel_id1(raw)
                        log.debug("cached sentinel id1=%s", raw)
                    # v0.50: only valid payloads reach here (bad ones `continue` above).
                    if not message.retain:
                        _live_at[topic] = _clock()
                        leaf = _topic_to_leaf(topic)
                        if leaf is not None:
                            _on_leaf_live(leaf)
            _mark_link_down()  # v0.54: session ended without an error (stop requested)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — reconnect loop
            _mark_link_down()  # v0.54: keeps the first-failure time across retries
            log.warning("MQTT error: %s; retry in 3s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                pass
