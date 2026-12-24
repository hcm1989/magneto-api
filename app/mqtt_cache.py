"""MQTT subscriber that caches Mystique power_w/V/A/Hz/Wh + Sabretooth status/DHT + Sentinel hello + d1–d9/kb/k1–k9/id1 + Apocalypse status.

v0.54: also tracks the API's own MQTT link state (monotonic), see link_down_for_s().
v0.70: capped in-memory HEALTH event log (link / leaf stale / device online|offline).
v0.72: optional JSON persistence (MAGNETO_STATE_PATH) for the six TTL leaves, power
       history, and events. Restored leaves never stamp _live_at; see README.
v0.73: energy today baselines (optional energy_day in state.json; schema_version 1).
v0.80: optional energy_hours sibling (today+yesterday buckets; schema_version 1).
v0.85: optional energy_days sibling (sealed Lisbon days, cap 62; schema_version 1).
v1.44: in-memory Sabretooth link-health tracker (app/sabretooth_link.py) fed by the status
       branch and the link up/down hooks. Not persisted; no new topic.
v1.50: per-topic live counts + Sabretooth DHT window stats (app/leaf_health.py), fed where every
       valid live payload is stamped. Not persisted; no new topic; TOPICS unchanged.
v1.61: read-only power_w window stats (app/power_stats.py) from one locked copy of the
       existing ring. Does not prune, persist, or publish.
v1.116: two exact Sabretooth LED mode/state subscriptions (read-only). Payloads stay
       raw bytes; live stamps are skipped so /telemetry/leaves/age keeps live_count 0.
"""
from __future__ import annotations

import asyncio
from collections import deque
import logging
import math
import os
import time

import aiomqtt

from app import loadshed as _ls
from app import loadshed_config as _lscfg
from app import loadshed_summary as _lssum
from app.mqtt_subscribe_only import SubscribeOnlyClient
from app.sabretooth_link import SabretoothLinkTracker
from app import leaf_health as _lh
from app import led_mode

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

# v1.27 (R1): the 16 existing retained relay state leaves (asteroid-m contracts/mqtt.md:15-20),
# exact topics only (SubscribeOnlyClient refuses wildcards). Read-only: never a command topic.
RELAY_IDS: tuple[str, ...] = tuple(f"{n:02d}" for n in range(16))
RELAY_STATE_TOPICS: tuple[str, ...] = tuple(
    f"qe/asteroid-m/sabretooth/relay/{rid}/state" for rid in RELAY_IDS
)
# v1.27: fixed name map (Helder, v1.26): 00 KB, 01-09 K1-K9, 10-15 Reserva 1-6. Code only, no edit path.
RELAY_NAMES: dict[str, str] = {
    "00": "KB",
    **{f"{n:02d}": f"K{n}" for n in range(1, 10)},
    **{f"{n:02d}": f"Reserva {n - 9}" for n in range(10, 16)},
}
_RELAY_BY_TOPIC: dict[str, str] = dict(zip(RELAY_STATE_TOPICS, RELAY_IDS))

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
) + RELAY_STATE_TOPICS + (
    "qe/asteroid-m/sabretooth/led/asteroid-m/mode/state",
    "qe/asteroid-m/sabretooth/led/outdoor/mode/state",
)

# v1.27: last accepted relay state per id + receipt wall time + retain flag + seen since (re)connect.
_relay_state: dict[str, str | None] = {rid: None for rid in RELAY_IDS}
_relay_last_seen_t: dict[str, float | None] = {rid: None for rid in RELAY_IDS}
_relay_from_retained: dict[str, bool] = {rid: False for rid in RELAY_IDS}
_relay_seen_since_connect: dict[str, bool] = {rid: False for rid in RELAY_IDS}
_relay_rejects: dict[str, int] = {rid: 0 for rid in RELAY_IDS}
# v1.30: box selector leaves (sentinel manual / auto) seen since the last (re)connect.
_box_seen_since_connect: dict[str, bool] = {"manual": False, "auto": False}
_relay_reject_warn_mono: dict[str, float] = {}

_last_power_w: float | None = None
# v0.69: bounded live power_w history (wall-clock t, watts)
# v0.89: maxlen=1800 ≈ 1 h @ ~2 s (Mystique power_w cadence 10 s → 2 s)
POWER_HISTORY_MAXLEN = 1800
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
# v0.90: power_w publishes every ~2 s (mystique poll_sched kPowerMs) -> own, tighter TTL
DEFAULT_POWER_STALE_TTL_S = 12.0

# v0.78: reject non-finite MQTT numerics at ingest (keep last good; no live stamp)
_REJECT_WARN_INTERVAL_S = 60.0
_reject_warn_mono: dict[str, float] = {}
_reject_counts: dict[str, int] = {}

# v0.82: stable key list for GET /telemetry/mystique/ingest (zeros when unseen)
NONFINITE_REJECT_FIELDS: tuple[str, ...] = (
    "power_w",
    "voltage_v",
    "current_a",
    "frequency_hz",
    "energy_wh",
    "dht_temperature_c",
    "dht_humidity_pct",
)


def nonfinite_reject_count(field: str) -> int:
    """pytest / ops: how many non-finite payloads were skipped for *field*."""
    return int(_reject_counts.get(field, 0))


def _note_nonfinite_reject(field: str, value: float) -> None:
    """Rate-limited warning (once / field / 60 s) + always bump counter."""
    _reject_counts[field] = _reject_counts.get(field, 0) + 1
    now = time.monotonic()
    last = _reject_warn_mono.get(field)
    if last is not None and now - last < _REJECT_WARN_INTERVAL_S:
        return
    _reject_warn_mono[field] = now
    log.warning(
        "ignore non-finite %s payload: %r (count=%d)",
        field,
        value,
        _reject_counts[field],
    )


def accept_finite(field: str, value: float) -> bool:
    """True if value may update the cache. Non-finite → warn (rate-limited) and False."""
    if isinstance(value, (int, float)) and math.isfinite(value):
        return True
    _note_nonfinite_reject(field, value)
    return False


def _parse_accept_float(field: str, raw: str, *, non_numeric_msg: str) -> float | None:
    """Worker+inject shared gate: float(raw) then accept_finite. None → skip (warned)."""
    try:
        value = float(raw)
    except ValueError:
        log.warning(non_numeric_msg, raw)
        return None
    if not accept_finite(field, value):
        return None
    return value


def _energy_live_hooks(value: float) -> bool:
    """v0.73/v0.75 live energy side-effects (no I/O).

    Returns True when a new daily snapshot was created. Caller persists:
    worker awaits save_state_now(); inject helpers call save_state_now_sync().
    Also clears esnap.consume_persist_request() so the flag does not linger.
    """
    accepted = False
    try:
        from app import energy_today as et

        accepted = bool(et.on_live_energy(value))
    except Exception as exc:  # noqa: BLE001
        log.warning("energy today hook isolated: %s", type(exc).__name__)
    if not accepted:
        return False
    created = False
    try:
        from app import energy_snapshots as esnap

        created = bool(esnap.on_live_energy(value))
        # Clear the flag either way; persist decision uses our return value
        # (honors mocks that return True without setting _persist_requested).
        esnap.consume_persist_request()
    except Exception as exc:  # noqa: BLE001
        log.warning("energy snapshots hook isolated: %s", type(exc).__name__)
    return created


def ingest_numeric_leaf(leaf: str, raw: str, *, retain: bool) -> tuple[bool, bool]:
    """Parse/accept/cache one Mystique numeric leaf (power/V/A/Hz/Wh).

    Shared by mqtt_worker and inject_*_for_tests so unit tests hit the real gate.
    Does not stamp _live_at (caller / worker fall-through does).
    Returns (applied, snapshot_created). snapshot_created is True only for a live
    energy_wh that created a new daily snapshot (caller must persist).
    """
    global _last_power_w, _last_voltage_v, _last_current_a, _last_frequency_hz
    global _last_energy_wh
    if leaf not in (
        "power_w",
        "voltage_v",
        "current_a",
        "frequency_hz",
        "energy_wh",
    ):
        raise ValueError(leaf)
    value = _parse_accept_float(
        leaf, raw, non_numeric_msg=f"ignore non-numeric {leaf} payload: %r"
    )
    if value is None:
        return False, False
    if leaf == "power_w":
        _last_power_w = value
        if not retain:
            _power_history.append((time.time(), value))
            # v0.91: today's peak — same live/finite gate as the history
            try:
                from app import power_peak as pp

                pp.on_live_power(value)
            except Exception as exc:  # noqa: BLE001
                log.warning("power peak hook isolated: %s", type(exc).__name__)
            # v0.98a: dry-run load-shed trigger sample (monotonic; isolated)
            try:
                _loadshed_on_power(value)
            except Exception as exc:  # noqa: BLE001
                log.warning("loadshed hook isolated: %s", type(exc).__name__)
    elif leaf == "voltage_v":
        _last_voltage_v = value
    elif leaf == "current_a":
        _last_current_a = value
    elif leaf == "frequency_hz":
        _last_frequency_hz = value
    elif leaf == "energy_wh":
        _last_energy_wh = value
    _note_raw_and_retain(leaf, raw, retain=retain)
    snapshot = False
    if leaf == "energy_wh" and not retain:
        snapshot = _energy_live_hooks(value)
    return True, snapshot


def ingest_dht_temperature(raw: str, *, retain: bool) -> bool:
    """Shared DHT temperature ingest (worker topic + inject)."""
    global _last_temperature_c
    value = _parse_accept_float(
        "dht_temperature_c",
        raw,
        non_numeric_msg="ignore non-numeric dht temperature: %r",
    )
    if value is None:
        return False
    _last_temperature_c = value
    _note_dht_raw(temp_raw=raw, retain=retain)
    return True


def ingest_dht_humidity(raw: str, *, retain: bool) -> bool:
    """Shared DHT humidity ingest (worker topic + inject)."""
    global _last_humidity_pct
    value = _parse_accept_float(
        "dht_humidity_pct",
        raw,
        non_numeric_msg="ignore non-numeric dht humidity: %r",
    )
    if value is None:
        return False
    _last_humidity_pct = value
    _note_dht_raw(hum_raw=raw, retain=retain)
    return True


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


def power_stale_ttl_s() -> float:
    """v0.90: MAGNETO_POWER_STALE_TTL_S (default 12); <= 0 disables power only; invalid/non-finite -> 12."""
    raw = os.environ.get("MAGNETO_POWER_STALE_TTL_S", "").strip()
    if not raw:
        return DEFAULT_POWER_STALE_TTL_S
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_POWER_STALE_TTL_S
    if not math.isfinite(value):
        return DEFAULT_POWER_STALE_TTL_S
    return value


def stale_ttl_for(leaf: str) -> float:
    """v0.90: per-leaf TTL. Global MAGNETO_STALE_TTL_S <= 0 disables every leaf (incl. power_w);
    otherwise power_w uses MAGNETO_POWER_STALE_TTL_S, the other leaves the global TTL."""
    ttl = stale_ttl_s()
    if ttl <= 0:
        return ttl
    if leaf == "power_w":
        return power_stale_ttl_s()
    return ttl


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
_boot_mono: float = time.monotonic()  # v0.82: uptime_s (Pi NTP wall jumps)
# v1.44: Sabretooth link health (memory only; counter start = _boot_t / _boot_mono)
_st_link = SabretoothLinkTracker(_boot_mono, _boot_t)
_live_count: dict[str, int] = {}  # v1.50: valid live (retain=0) payloads per topic since start
_dht_stats = _lh.DhtStats(_boot_mono, _boot_t)  # v1.50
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

# v0.72 persistence — six TTL leaves only (raw MQTT payload strings + wall time of last LIVE)
# Restored marker: wall age for 504 "restored, last update N s ago"; never written into _live_at.
# True age is at most the restored age, so it can only overstate staleness (equal retain keeps it).
_TTL_LEAF_KEYS: tuple[str, ...] = (
    "power_w",
    "voltage_v",
    "current_a",
    "frequency_hz",
    "energy_wh",
    "dht",
)
_raw_by_leaf: dict[str, str | None] = {k: None for k in _TTL_LEAF_KEYS}
# dht uses two raws joined only for save; tracked separately:
_raw_dht_temp: str | None = None
_raw_dht_hum: str | None = None
_live_wall_at: dict[str, float] = {}  # topic -> wall time of last live stamp
_restored_wall: dict[str, float | None] = {k: None for k in _TTL_LEAF_KEYS}
_restored_raw: dict[str, str | None] = {k: None for k in _TTL_LEAF_KEYS}  # dht: "temp\0hum"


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
    """Append if state differs from last logged for key (dedupe).

    v1.57: a sabretooth restore seeds this last state, so a later live repeat of
    the restored state appends nothing (T9). Identical states are never re-logged.
    """
    if _event_last_state.get(key) == state:
        return
    _event_last_state[key] = state
    ev: dict[str, object] = {"t": float(t if t is not None else time.time()), "key": key, "state": state}
    if dur_s is not None:
        ev["dur_s"] = int(dur_s)
    _events.append(ev)
    log.info("event %s %s%s", key, state, f" dur_s={dur_s}" if dur_s is not None else "")



async def get_ingest_health_snapshot() -> dict[str, object]:
    """v0.82: lock-safe copy of ingest counters + live ages (no I/O, no await inside lock)."""
    from app import energy_today as et

    now_mono = _clock()
    async with _lock:
        boot = float(_boot_t)
        boot_mono = float(_boot_mono)
        rejects = {k: int(_reject_counts.get(k, 0)) for k in NONFINITE_REJECT_FIELDS}
        relay_rejects = {rid: int(_relay_rejects.get(rid, 0)) for rid in RELAY_IDS}
        ages: dict[str, float | None] = {}
        for leaf in _LEAF_KEYS:
            topics = _leaf_topics(leaf)
            if not topics or not all(tp in _live_at for tp in topics):
                ages[leaf] = None
            else:
                ages[leaf] = float(max(now_mono - _live_at[tp] for tp in topics))
    energy = et.ingest_health_energy()
    return {
        "boot_t": boot,
        "uptime_s": float(now_mono - boot_mono),
        "nonfinite_rejects": rejects,
        "relay_state_rejects": relay_rejects,
        "fine_seen": energy["fine_seen"],
        "last_absorb": energy["last_absorb"],
        "coarse_hold": energy["coarse_hold"],
        "rebaseline": energy["rebaseline"],
        "live_age_s": ages,
    }


async def get_leaves_age_snapshot() -> dict[str, object]:
    """v1.50: lock-safe per-topic live ages and counts (no I/O, no await inside lock)."""
    from app import energy_today as et

    tz = et.load_zone()
    grace = link_grace_s()
    async with _lock:
        return _lh.leaves_age_body(
            TOPICS,
            dict(_live_at),
            dict(_live_wall_at),
            dict(_live_count),
            now_mono=_clock(),
            now_wall=time.time(),
            start_mono=_boot_mono,
            start_wall=_boot_t,
            link_down_for_s=link_down_for_s(),
            grace_s=grace,
            tz=tz,
        )


async def get_dht_stats_snapshot() -> dict[str, object] | None:
    """v1.50: lock-safe DHT window stats; None when no live DHT sample since start."""
    from app import energy_today as et

    tz = et.load_zone()
    grace = link_grace_s()
    async with _lock:
        if not _dht_stats.has_samples():
            return None
        return _dht_stats.snapshot(_clock(), time.time(), link_down_for_s(), grace, tz)


async def get_sabretooth_link_snapshot() -> dict[str, object]:
    """v1.44: lock-safe Sabretooth link-health body (no I/O, no await inside lock)."""
    from app import energy_today as et

    tz = et.load_zone()
    grace = link_grace_s()
    async with _lock:
        now_mono = _clock()
        now_wall = time.time()
        return _st_link.snapshot(
            now_mono,
            now_wall,
            link_down_for_s(),
            grace,
            tz,
            last_live_wall=_live_wall_at.get(STATUS_TOPIC),
        )


# v1.06: the 11 Sentinel inputs the clients' 5 s inputs line reads (K1–K9 + manual/auto).
SENTINEL_INPUT_KEYS: tuple[str, ...] = tuple(_lscfg.K_KEYS) + ("manual", "auto")


async def get_sentinel_inputs_snapshot() -> dict[str, object]:
    """v1.06: one lock-consistent read of Sabretooth status + the 11 inputs. Read-only, no I/O.

    Mirrors the single routes exactly: a leaf never seen -> null (route 503); a leaf seen while the
    MQTT link is down longer than the grace -> null and named in link_down (route 504); else value.
    """
    async with _lock:
        vals = {k: globals().get(f"_last_sentinel_{k}") for k in SENTINEL_INPUT_KEYS}
        st = _last_status
    grace = link_grace_s()
    down = link_down_for_s()
    past = grace > 0 and down is not None and down > grace
    leaves: dict[str, str | None] = {}
    link_down: list[str] = []
    for k in SENTINEL_INPUT_KEYS:
        v = vals[k]
        if v is not None and past:
            link_down.append(k)
            v = None
        leaves[k] = v
    status_link_down = st is not None and past
    return {
        "status": None if status_link_down else st,
        "status_link_down": status_link_down,
        "leaves": leaves,
        "link_down": link_down,
        "mqtt_down_for_s": None if grace <= 0 or down is None else round(down),
        "as_of_t": time.time(),
    }


# v1.10: every Sentinel leaf the clients' 12 s render reads, in route order (route-form names).
SENTINEL_SNAPSHOT_KEYS: tuple[str, ...] = (
    "door", "manual", "auto", "cmd-230v",
    "d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8", "d9", "kb",
    "k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "id1",
)


async def get_sentinel_snapshot() -> dict[str, object]:
    """v1.10: one lock-consistent read of Sabretooth status + all 24 Sentinel leaves. Read-only, no I/O.

    Same envelope and rules as get_sentinel_inputs_snapshot (v1.06): a leaf never seen -> null and not
    in link_down (its route says 503 — never-seen beats link-down); a seen leaf while the MQTT link is
    down longer than the grace -> null and named in link_down (route 504); else the value.
    """
    async with _lock:
        vals = {k: globals().get("_last_sentinel_" + k.replace("-", "_")) for k in SENTINEL_SNAPSHOT_KEYS}
        st = _last_status
    grace = link_grace_s()
    down = link_down_for_s()
    past = grace > 0 and down is not None and down > grace
    leaves: dict[str, str | None] = {}
    link_down: list[str] = []
    for k in SENTINEL_SNAPSHOT_KEYS:
        v = vals[k]
        if v is not None and past:
            link_down.append(k)
            v = None
        leaves[k] = v
    status_link_down = st is not None and past
    return {
        "status": None if status_link_down else st,
        "status_link_down": status_link_down,
        "leaves": leaves,
        "link_down": link_down,
        "mqtt_down_for_s": None if grace <= 0 or down is None else round(down),
        "as_of_t": time.time(),
    }


def ingest_relay_state(rid: str, raw: str, *, retain: bool) -> bool:
    """v1.27: accept exactly ON|OFF (after strip) for relay *rid*; else keep the old value and count."""
    if raw not in ("ON", "OFF"):
        _relay_rejects[rid] = _relay_rejects.get(rid, 0) + 1
        now = time.monotonic()
        last = _relay_reject_warn_mono.get(rid)
        if last is None or now - last >= _REJECT_WARN_INTERVAL_S:
            _relay_reject_warn_mono[rid] = now
            log.warning("ignore bad relay %s state payload: %r (count=%d)", rid, raw, _relay_rejects[rid])
        return False
    _relay_state[rid] = raw
    _relay_last_seen_t[rid] = time.time()  # receipt time, also on retained replay
    _relay_from_retained[rid] = bool(retain)
    _relay_seen_since_connect[rid] = True
    return True


async def _ingest_relay_state_locked(rid: str, raw: str, retain: bool) -> bool:
    async with _lock:
        return ingest_relay_state(rid, raw, retain=retain)


async def _ingest_led_mode_locked(topic: str, payload: bytes, retain: bool) -> bool:
    async with _lock:
        return led_mode.ingest(topic, payload, retain=retain)


def box_mode(manual: str | None, auto: str | None, manual_fresh: bool, auto_fresh: bool) -> str:
    """v1.30: box selector mode for display (never the load-shed gate; that stays loadshed.derive_mode).

    unknown = either leaf not seen since the API (re)connected (one leaf never seen is unknown, never
    invalid). invalid = both fresh and both ON or both OFF. Bits are active-LOW on the board; the
    payload ON means asserted (sabretooth src/sentinel.cpp:97-98).
    """
    if not (manual_fresh and auto_fresh) or manual not in ("ON", "OFF") or auto not in ("ON", "OFF"):
        return "unknown"
    if manual == "ON" and auto == "OFF":
        return "manual"
    if auto == "ON" and manual == "OFF":
        return "auto"
    return "invalid"


async def get_relays_snapshot() -> dict[str, object]:
    """v1.27: read-only state of the 16 relays + name map. No I/O.

    stale = status offline (LWT) / unknown, or link down past the grace, or not seen since the last
    (re)connect. Stale keeps the last value. echo_only_arming_unconfirmed is always True: the API
    cannot see serial and an unarmed live16 board echoes state in dry-run.
    """
    async with _lock:
        st = _last_status
        rows = [
            (rid, _relay_state[rid], _relay_last_seen_t[rid], _relay_from_retained[rid], _relay_seen_since_connect[rid])
            for rid in RELAY_IDS
        ]
        b_manual, b_auto = _last_sentinel_manual, _last_sentinel_auto
        b_mf, b_af = _box_seen_since_connect["manual"], _box_seen_since_connect["auto"]
    grace = link_grace_s()
    down = link_down_for_s()
    past = grace > 0 and down is not None and down > grace
    status_link_down = st is not None and past
    status = None if status_link_down else st
    relays = []
    for rid, val, seen_t, from_ret, seen in rows:
        stale = status != "online" or past or not seen or val is None
        relays.append({
            "id": rid,
            "name": RELAY_NAMES[rid],
            "state": val if val is not None else "unknown",
            "last_seen_t": seen_t,
            "from_retained": from_ret,
            "stale": stale,
            "mode": "unknown",  # v1.30: no per-relay mode source exists (option c closed)
            "mode_source": None,
        })
    # v1.30: stale on status offline (LWT) / unknown, link down past grace, or a leaf unseen since
    # (re)connect -- never on age alone: the leaves are retained, so a stale 'auto' can look live.
    b_stale = status != "online" or past or not (b_mf and b_af)
    return {
        "status": status,
        "status_link_down": status_link_down,
        "echo_only_arming_unconfirmed": True,
        "box_mode": {"mode": box_mode(b_manual, b_auto, b_mf, b_af), "manual": b_manual, "auto": b_auto, "stale": b_stale},
        "relays": relays,
    }


async def get_led_mode_snapshot() -> dict[str, object]:
    """v1.116: one lock-consistent read of Sabretooth LED strip modes. No I/O.

    Copies status, link state, and LED strip state under ``_lock`` (no await inside),
    then builds the body with ``led_mode.build_snapshot``.
    """
    async with _lock:
        st = _last_status
        down = link_down_for_s()
        grace = link_grace_s()
        strips_state = led_mode.copy_state()
        now = time.time()
    past = grace > 0 and down is not None and down > grace
    status_link_down = st is not None and past
    status = None if status_link_down else st
    return led_mode.build_snapshot(status, status_link_down, past, strips_state, now)


# v1.13: Mystique's five live leaves (the single routes' order, app/main.py), no dht.
MYSTIQUE_SNAPSHOT_KEYS: tuple[str, ...] = ("power_w", "voltage_v", "current_a", "frequency_hz", "energy_wh")


def fresh_detail(leaf: str, *topics: str) -> str | None:
    """v0.50/v0.72/v0.90 TTL rule as a pure check: the 504 detail, or None when live-fresh.

    Shared by app.main._require_fresh and get_mystique_snapshot so both say exactly the same thing.
    """
    ttl = stale_ttl_for(leaf)
    if ttl <= 0:
        return None
    age = live_age_s(*topics)
    if age is None:
        restored_age = restored_wall_age_s(leaf)
        if restored_age is not None:
            # Negative ages clamped to 0 inside restored_wall_age_s
            return f"{leaf} stale: restored, last update {restored_age:.0f} s ago"
        return f"{leaf} stale: retained value, age unknown (ttl {ttl:g} s)"
    if age > ttl:
        return f"{leaf} stale: last update {age:.0f} s ago (ttl {ttl:g} s)"
    return None


def link_detail(leaf: str) -> str | None:
    """v0.54 link rule as a pure check: the 504 detail, or None when the link is within the grace."""
    grace = link_grace_s()
    if grace <= 0:
        return None
    down = link_down_for_s()
    if down is None or down <= grace:
        return None
    return f"{leaf} stale: mqtt link down {down:.0f} s (grace {grace:g} s)"


async def get_mystique_snapshot() -> dict[str, object]:
    """v1.13: one lock-consistent read of Mystique's five leaves. Read-only, no I/O.

    Per leaf, the single route's outcome at the same instant (order 503 -> link 504 -> TTL 504):
    never seen -> null (route 503; never-seen beats link-down); link down past the grace -> null and
    named in link_down; not live-fresh -> null and stale[leaf] = the route's exact 504 detail; else the
    value. energy_kwh = round(energy_wh / 1000, 3), null with energy_wh.
    """
    async with _lock:
        parts = _mystique_snapshot_locked()
    return _mystique_snapshot_body(*parts, time.time())


def _mystique_snapshot_locked() -> tuple:
    """v1.21: the snapshot's gate; caller holds _lock (shared by /snapshot and /power/recent)."""
    vals = {k: globals()["_last_" + k] for k in MYSTIQUE_SNAPSHOT_KEYS}
    details: dict[str, str] = {}
    down_keys: list[str] = []
    for k in MYSTIQUE_SNAPSHOT_KEYS:
        if vals[k] is None:
            continue
        ld = link_detail(k)
        if ld is not None:
            down_keys.append(k)
            vals[k] = None
            continue
        fd = fresh_detail(k, *_leaf_topics(k))
        if fd is not None:
            details[k] = fd
            vals[k] = None
    return vals, details, down_keys, link_grace_s(), link_down_for_s()


def _mystique_snapshot_body(vals, details, down_keys, grace, down, as_of_t: float) -> dict[str, object]:
    leaves: dict[str, float | None] = dict(vals)
    wh = vals["energy_wh"]
    leaves["energy_kwh"] = None if wh is None else round(wh / 1000, 3)
    return {
        "leaves": leaves,
        "stale": details,
        "link_down": down_keys,
        "mqtt_down_for_s": None if grace <= 0 or down is None else round(down),
        "as_of_t": as_of_t,
    }


POWER_RECENT_DEFAULT_S = 90
POWER_RECENT_MIN_S = 10
POWER_RECENT_MAX_S = 3600
POWER_RECENT_UNAVAILABLE = "no power_w history yet"  # = GET /telemetry/mystique/power/history 503 detail


async def get_mystique_power_recent(window_s: int) -> dict[str, object]:
    """v1.21: GET /telemetry/mystique/snapshot + the last ``window_s`` of /power/history in ONE _lock read.

    snapshot: byte-for-byte the /snapshot body at that instant. history: the /power/history 200 body with
    samples t >= last_t - window_s (server time of the last sample), min_w / max_w over that tail, now_w
    null until the first live power_w; null + unavailable["history"] when empty (route 503). Read-only, no I/O.
    """
    now = time.time()
    cutoff = now - POWER_HISTORY_WINDOW_S
    async with _lock:
        parts = _mystique_snapshot_locked()
        while _power_history and _power_history[0][0] < cutoff:
            _power_history.popleft()
        hist = list(_power_history)
        live = live_age_s(POWER_TOPIC) is not None
    as_of = time.time()
    history: dict[str, object] | None = None
    unavailable: dict[str, str] = {}
    if not hist:
        unavailable["history"] = POWER_RECENT_UNAVAILABLE
    else:
        last_t = hist[-1][0]
        tail = [[t, w] for t, w in hist if t >= last_t - window_s]
        ws = [w for _, w in tail]
        history = {"window_s": int(window_s), "samples": tail, "min_w": min(ws), "max_w": max(ws),
                   "now_w": ws[-1] if live else None}
    return {
        "snapshot": _mystique_snapshot_body(*parts, as_of),
        "history": history,
        "unavailable": unavailable,
        "window_s": int(window_s),
        "as_of_t": as_of,
    }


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
    _st_link.on_api_link_up(up_mono, up_t)  # v1.44
    # Next status message per device key (retained replay or first live) = silent baseline
    for dkey in ("sabretooth", "apocalypse"):
        _device_seen_since_connect[dkey] = False
    # v1.27: every relay state is unverified until it is seen again after this (re)connect
    for rid in RELAY_IDS:
        _relay_seen_since_connect[rid] = False
    # v1.30: the box selector leaves are unverified until seen again after this (re)connect
    for k in _box_seen_since_connect:
        _box_seen_since_connect[k] = False
    # v1.116: LED strip modes are unverified until seen again after this (re)connect
    led_mode.mark_unseen()
    # v0.91 Q2: first power_w after each link-up never counts for the peak
    from app import power_peak as pp

    pp.note_link_up()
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
        _st_link.on_api_link_down(_link_down_since, _link_down_wall)  # v1.44: up -> down only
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
    """Background: log 'stale' when live age > TTL; suppress while link down.

    v0.90: TTL is per leaf (stale_ttl_for); a leaf with TTL <= 0 is skipped.
    """
    if _link_is_down():
        # Suppress: mark leaves that *would* be stale so they get no 'fresh' later
        for key in _LEAF_KEYS:
            ttl = stale_ttl_for(key)
            if ttl <= 0:
                continue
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
        ttl = stale_ttl_for(key)
        if ttl <= 0:
            continue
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
    v1.57 exception, sabretooth only: if the last logged state is offline and the
    silent value is online, append one close-only online event (no dur_s). t is an
    upper-bound observation time for the close, not the true flip instant; the
    client-visible span is an upper bound. Every other silent combination emits
    nothing (including apocalypse, which stays on the history-only path).
    Later live changes use the 10 s flip debounce; link-down still suppresses.
    """
    if value not in ("online", "offline"):
        return
    silent = (not live) or (not _device_seen_since_connect.get(key, False))
    if silent:
        # Refresh baseline to the true retained/current state and clear any
        # pending debounce. Log nothing, except the sabretooth close-only case.
        _device_baseline[key] = value
        _device_seen_since_connect[key] = True
        task = _device_pending_tasks.get(key)
        if task is not None and not task.done():
            task.cancel()
        _device_pending_tasks[key] = None
        _device_pending[key] = None
        # v1.57 close-only. t is an upper-bound observation time for the close,
        # not the true flip instant; the client-visible span is an upper bound.
        # No dur_s. Every other silent combination emits nothing.
        if (
            key == "sabretooth"
            and _event_last_state.get(key) == "offline"
            and value == "online"
        ):
            offline_row_t: float | None = None
            for ev in reversed(_events):
                if ev.get("key") == "sabretooth" and ev.get("state") == "offline":
                    offline_row_t = float(ev["t"])  # type: ignore[arg-type]
                    break
            if offline_row_t is None:
                offline_row_t = time.time() - 1
            _append_event(
                "sabretooth",
                "online",
                t=max(time.time(), offline_row_t + 1),
            )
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



# --- v0.98a load-shed DRY-RUN ("would shed" only; ZERO command path) ------------------
# Deterministic evaluator (app/loadshed.py) fed from this cache on the 5 s events tick.
# Logs would_shed / would_restore / held / ready under key "loadshed". Never publishes.
_LS_SENTINEL_KEYS: tuple[str, ...] = _lscfg.K_KEYS
_ls_engine: "_ls.Engine | None" = None
_ls_key: tuple[str, str | None, str] | None = None
_ls_mode: str = "off"
_ls_error: str | None = None
_ls_table_n: int = 0


def _loadshed_reset() -> None:
    global _ls_engine, _ls_key, _ls_mode, _ls_error, _ls_table_n
    _ls_engine = None
    _ls_key = None
    _ls_mode = "off"
    _ls_error = None
    _ls_table_n = 0


def _loadshed_engine() -> "_ls.Engine | None":
    """(Re)build from env when MAGNETO_LOADSHED / table path change; off -> None."""
    global _ls_engine, _ls_key, _ls_mode, _ls_error, _ls_table_n
    mode, err, path = _lscfg.read_env()
    key = (mode, err, path)
    if key == _ls_key:
        return _ls_engine
    _ls_key = key
    _ls_mode = mode
    _ls_error = err
    _ls_engine = None
    _ls_table_n = 0
    if err == "bad_mode":
        log.warning("MAGNETO_LOADSHED not in off|dryrun; treated as off")
    if mode != "dryrun":
        return None
    table, terr = _lscfg.load_table(path)
    if terr is not None:
        _ls_error = terr
        log.warning("loadshed table invalid; never decides")
    _ls_table_n = len(table)
    _ls_engine = _ls.Engine(table)
    log.info("loadshed DRY-RUN enabled (entries=%d)", len(table))
    return _ls_engine


def _loadshed_on_power(value: float) -> None:
    eng = _loadshed_engine()
    if eng is not None:
        eng.on_power_sample(_clock(), value)


def _ttl_or(leaf: str, fallback: float) -> float:
    ttl = stale_ttl_for(leaf)
    return ttl if ttl > 0 else fallback


def _loadshed_inputs() -> "_ls.Inputs":
    p_age = live_age_s(POWER_TOPIC)
    power_fresh = p_age is not None and p_age <= _ttl_or("power_w", _lscfg.POWER_TTL_FALLBACK_S)
    v_age = live_age_s(VOLTAGE_TOPIC)
    i_age = live_age_s(CURRENT_TOPIC)
    v = _last_voltage_v if v_age is not None and v_age <= _ttl_or("voltage_v", DEFAULT_STALE_TTL_S) else None
    i = _last_current_a if i_age is not None and i_age <= _ttl_or("current_a", DEFAULT_STALE_TTL_S) else None
    ks = {k: globals().get(f"_last_sentinel_{k}") for k in _LS_SENTINEL_KEYS}
    sabre_ok = (
        _last_status == "online"
        and bool(_device_seen_since_connect.get("sabretooth"))
        and all(x is not None for x in ks.values())
        and _last_sentinel_manual is not None
        and _last_sentinel_auto is not None
    )
    return _ls.Inputs(
        link_up=not _link_is_down(),
        sabretooth_ok=sabre_ok,
        manual=_last_sentinel_manual,
        auto=_last_sentinel_auto,
        power_fresh=power_fresh,
        voltage_v=v,
        current_a=i,
        k_inputs=ks,
    )


def _append_loadshed_event(ev: dict[str, object]) -> None:
    """Sibling of _append_event: same deque, key 'loadshed'; engine already dedupes held."""
    out: dict[str, object] = {"t": float(time.time()), "key": "loadshed"}
    out.update(ev)
    _events.append(out)
    log.info("event loadshed %s %s", ev.get("state"), ev.get("k") or ev.get("reason") or "")


def _loadshed_tick() -> None:
    """Called under _lock from events_worker. Off -> no-op."""
    eng = _loadshed_engine()
    if eng is None:
        _lssum.pause()
        return
    now_mono = _clock()
    for ev in eng.tick(_loadshed_inputs(), now_mono):
        _append_loadshed_event(ev)
        _lssum.on_event(ev, float(time.time()))
    # v0.100: daily summary — book held seconds (prev tick's reason) and coverage
    _lssum.on_tick(eng.held_reason, float(time.time()), now_mono)


async def get_loadshed_snapshot() -> dict[str, object]:
    async with _lock:
        eng = _loadshed_engine()
        body: dict[str, object] = {
            "mode": _ls_mode,
            "config_error": _ls_error,
            "table_n": _ls_table_n,
            "gate": "off",
            "raised": False,
            "by": None,
            "value": None,
            "would_shed": [],
            "sheds_last_hour": 0,
            "dryrun": True,
        }
        if eng is not None:
            body.update(eng.status())
        return body


async def get_loadshed_summary() -> dict[str, object] | None:
    """v0.100: today + yesterday dry-run summary; None if the zone cannot be loaded."""
    async with _lock:
        _loadshed_engine()
        snap = _lssum.snapshot(float(time.time()))
        if snap is None:
            return None
        body: dict[str, object] = {"tz": snap["tz"], "mode": _ls_mode, "dryrun": True}
        body.update({k: v for k, v in snap.items() if k != "tz"})
        return body


async def events_worker(stop: asyncio.Event) -> None:
    """v0.70: every 5 s — mqtt grace down + leaf stale checks."""
    while not stop.is_set():
        try:
            async with _lock:
                _check_mqtt_grace()
                _check_leaf_stale()
                _loadshed_tick()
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


def restored_wall_age_s(leaf: str) -> float | None:
    """Wall age for a restored TTL leaf, or None if not restored.

    Negative ages (clock stepped backwards) are clamped to 0 — restored values
    stay 504 regardless; systemd-time-wait-sync is not required (60 s future /
    24 h guards on load cover wild clocks).
    """
    t = _restored_wall.get(leaf)
    if t is None:
        return None
    age = time.time() - t
    if age < 0:
        return 0.0
    return age


def clear_restored(leaf: str) -> None:
    _restored_wall[leaf] = None
    _restored_raw[leaf] = None


def _note_raw_and_retain(leaf: str, raw: str, *, retain: bool) -> None:
    """Track raw payload; on retain vs restored, compare RAW strings (not floats).

    Equal → keep restored age (true age is at most the restored age, so it can
    only overstate staleness). Different → clear restored → age unknown path.
    dht: caller passes a sentinel; use note_dht_raw instead.
    """
    if leaf == "dht":
        return
    _raw_by_leaf[leaf] = raw
    if not retain:
        clear_restored(leaf)
        return
    if _restored_wall.get(leaf) is None:
        return
    prev = _restored_raw.get(leaf)
    if prev is not None and prev == raw:
        return  # keep restored age
    clear_restored(leaf)


def _note_dht_raw(*, temp_raw: str | None = None, hum_raw: str | None = None, retain: bool) -> None:
    global _raw_dht_temp, _raw_dht_hum
    if temp_raw is not None:
        _raw_dht_temp = temp_raw
    if hum_raw is not None:
        _raw_dht_hum = hum_raw
    if not retain:
        clear_restored("dht")
        return
    if _restored_wall.get("dht") is None:
        return
    if _raw_dht_temp is None or _raw_dht_hum is None:
        return
    prev = _restored_raw.get("dht")
    cur = f"{_raw_dht_temp}\0{_raw_dht_hum}"
    # dht keeps restored age only if BOTH temperature and humidity match
    if prev is not None and prev == cur:
        return
    clear_restored("dht")


def _stamp_live_wall(topic: str) -> None:
    _live_wall_at[topic] = time.time()
    _note_live_v150(topic)


def _note_live_v150(topic: str) -> None:
    """v1.50: count the live payload; feed DHT stats. Called right after both live stamps."""
    _live_count[topic] = _live_count.get(topic, 0) + 1
    if topic == DHT_TEMP_TOPIC and _last_temperature_c is not None:
        _dht_stats.on_sample("temperature_c", _last_temperature_c, _live_at[topic], _live_wall_at[topic])
    elif topic == DHT_HUM_TOPIC and _last_humidity_pct is not None:
        _dht_stats.on_sample("humidity_pct", _last_humidity_pct, _live_at[topic], _live_wall_at[topic])



async def get_power_history_snapshot() -> list[tuple[float, float]]:
    """Prune and return history under _lock (oldest first)."""
    now = time.time()
    cutoff = now - POWER_HISTORY_WINDOW_S
    async with _lock:
        while _power_history and _power_history[0][0] < cutoff:
            _power_history.popleft()
        return list(_power_history)


async def get_mystique_continuity_snapshot(window_s: int) -> dict[str, object] | None:
    """v1.58: read-only continuity from ``_power_history``, mqtt rows in ``_events``, and ``_boot_t``.

    Copies under the cache lock and does not prune, publish, or persist. None when no
    power_w sample falls inside the requested window (route detail: no power_w history yet).
    """
    from app import energy_today as et
    from app.mystique_continuity import build_continuity

    tz = et.load_zone()
    grace = link_grace_s()
    threshold = power_stale_ttl_s()
    async with _lock:
        samples = list(_power_history)
        events = [dict(ev) for ev in _events]
        boot_t = float(_boot_t)
        boot_mono = float(_boot_mono)
        now_mono = _clock()
        down = link_down_for_s()
        as_of = time.time()
        ring_len = len(_power_history)
    return build_continuity(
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
        ring_cap=POWER_HISTORY_MAXLEN,
        history_window_s=int(POWER_HISTORY_WINDOW_S),
        topic=POWER_TOPIC,
    )


async def get_mystique_power_stats_snapshot(window_s: int) -> dict[str, object] | None:
    """v1.61: one locked snapshot of the power ring for ``/power/stats``.

    Inside the lock: the ring copy, ``time.time()``, one ``_clock`` read, the
    power topic's live stamp, ``_link_down_since``, and ``stale_ttl_for("power_w")``.
    Does not call ``live_age_s`` or ``link_down_for_s`` (each would read the clock
    again) and does not prune, mutate, persist, or publish. Zone and the stats
    math run after the lock, on the copies, in ``app.power_stats``.
    """
    from app import energy_today as et
    from app.power_stats import build_power_stats
    from app.state_persist import state_path

    async with _lock:
        samples = list(_power_history)
        as_of_t = time.time()
        now_mono = _clock()
        live_at = _live_at.get(POWER_TOPIC)
        link_down_since = _link_down_since
        ttl = stale_ttl_for("power_w")
    return build_power_stats(
        samples,
        as_of_t=as_of_t,
        window_s=int(window_s),
        now_mono=now_mono,
        live_at=live_at,
        link_down_since=link_down_since,
        power_ttl_s=ttl,
        tz=et.load_zone(),
        ring_persist_capable=state_path() is not None,
        topic=POWER_TOPIC,
    )


async def _set_status(value: str) -> None:
    global _last_status
    async with _lock:
        _last_status = value



async def _set_sentinel_door(value: str) -> None:
    global _last_sentinel_door
    async with _lock:
        _last_sentinel_door = value


async def _set_sentinel_manual(value: str) -> None:
    global _last_sentinel_manual
    async with _lock:
        _last_sentinel_manual = value
        _box_seen_since_connect["manual"] = True


async def _set_sentinel_auto(value: str) -> None:
    global _last_sentinel_auto
    async with _lock:
        _last_sentinel_auto = value
        _box_seen_since_connect["auto"] = True


async def _set_sentinel_cmd_230v(value: str) -> None:
    global _last_sentinel_cmd_230v
    async with _lock:
        _last_sentinel_cmd_230v = value


async def _set_apocalypse_status(value: str) -> None:
    global _last_apocalypse_status
    async with _lock:
        _last_apocalypse_status = value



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
            async with SubscribeOnlyClient(
                factory=aiomqtt.Client,  # v0.98a: wrapped; the raw client is never exposed
                allowed_topics=TOPICS,
                hostname=host,
                port=port,
                username=username,
                password=password,
                identifier="magneto-api",  # v1.36: distinct from magneto-api-relay-cmd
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
                        applied, _snap = ingest_numeric_leaf(
                            "power_w", raw, retain=bool(message.retain)
                        )
                        if not applied:
                            continue
                        log.debug(
                            "cached power_w=%s live=%s",
                            get_last_power_w(),
                            not message.retain,
                        )
                        # v0.91 Q1: new peak -> rate-limited (30 s) state save
                        from app import power_peak as pp

                        if pp.consume_save_request():
                            await save_state_now()
                    elif topic in _RELAY_BY_TOPIC:
                        rid = _RELAY_BY_TOPIC[topic]
                        ok = await _ingest_relay_state_locked(rid, raw, bool(message.retain))
                        if ok:
                            log.debug("cached relay %s=%s retained=%s", rid, raw, bool(message.retain))
                    elif topic in led_mode.BY_TOPIC:
                        payload = bytes(message.payload)
                        ok = await _ingest_led_mode_locked(topic, payload, bool(message.retain))
                        if ok:
                            log.debug(
                                "cached led mode %s retained=%s",
                                led_mode.BY_TOPIC[topic],
                                bool(message.retain),
                            )
                        continue
                    elif topic == STATUS_TOPIC:
                        if raw not in ("online", "offline"):
                            log.warning("ignore bad sabretooth status payload: %r", raw)
                            _st_link.on_rejected()  # v1.44
                            continue
                        # v1.44: read before _note_device_status sets it
                        first = not _device_seen_since_connect["sabretooth"]
                        await _set_status(raw)
                        _st_link.on_status(raw, bool(message.retain), first, _clock(), time.time())
                        _note_device_status("sabretooth", raw, live=not message.retain)
                        log.debug("cached sabretooth status=%s", raw)
                    elif topic == DHT_TEMP_TOPIC:
                        if not ingest_dht_temperature(
                            raw, retain=bool(message.retain)
                        ):
                            continue
                        log.debug(
                            "cached dht temperature_c=%s", get_last_dht()[0]
                        )
                    elif topic == DHT_HUM_TOPIC:
                        if not ingest_dht_humidity(
                            raw, retain=bool(message.retain)
                        ):
                            continue
                        log.debug(
                            "cached dht humidity_pct=%s", get_last_dht()[1]
                        )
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
                        applied, _snap = ingest_numeric_leaf(
                            "voltage_v", raw, retain=bool(message.retain)
                        )
                        if not applied:
                            continue
                        log.debug("cached voltage_v=%s", get_last_voltage_v())
                    elif topic == CURRENT_TOPIC:
                        applied, _snap = ingest_numeric_leaf(
                            "current_a", raw, retain=bool(message.retain)
                        )
                        if not applied:
                            continue
                        log.debug("cached current_a=%s", get_last_current_a())
                    elif topic == FREQUENCY_TOPIC:
                        applied, _snap = ingest_numeric_leaf(
                            "frequency_hz", raw, retain=bool(message.retain)
                        )
                        if not applied:
                            continue
                        log.debug("cached frequency_hz=%s", get_last_frequency_hz())
                    elif topic == ENERGY_TOPIC:
                        applied, snapshot = ingest_numeric_leaf(
                            "energy_wh", raw, retain=bool(message.retain)
                        )
                        if not applied:
                            continue
                        if snapshot:
                            await save_state_now()
                        log.debug("cached energy_wh=%s", get_last_energy_wh())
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
                        _stamp_live_wall(topic)
                        leaf = _topic_to_leaf(topic)
                        if leaf is not None:
                            _on_leaf_live(leaf)
            _mark_link_down()  # v0.54: session ended without an error (stop requested)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — reconnect loop
            _mark_link_down()  # v0.54: keeps the first-failure time across retries
            log.warning("MQTT error: %s; retry in 3s", exc)
            retry = 0.05 if os.environ.get("MAGNETO_TEST_FAST") else 3.0
            try:
                await asyncio.wait_for(stop.wait(), timeout=retry)
            except asyncio.TimeoutError:
                pass



# --- v0.72 state snapshot / restore -------------------------------------------------

def _leaf_live_wall(leaf: str) -> float | None:
    topics = _leaf_topics(leaf)
    if not topics:
        return None
    walls = [_live_wall_at[t] for t in topics if t in _live_wall_at]
    if len(walls) != len(topics):
        return None
    return min(walls)


def build_state_payload() -> dict:
    """Build JSON-serialisable snapshot (no secrets, no link/debounce/mono)."""
    leaves: dict[str, object] = {}
    # power_w
    if _last_power_w is not None and _raw_by_leaf.get("power_w") is not None:
        t = _leaf_live_wall("power_w") or _restored_wall.get("power_w")
        if t is not None:
            leaves["power_w"] = {"v": _raw_by_leaf["power_w"], "t": float(t)}
    for leaf, getter in (
        ("voltage_v", get_last_voltage_v),
        ("current_a", get_last_current_a),
        ("frequency_hz", get_last_frequency_hz),
        ("energy_wh", get_last_energy_wh),
    ):
        val = getter()
        raw = _raw_by_leaf.get(leaf)
        if val is not None and raw is not None:
            t = _leaf_live_wall(leaf) or _restored_wall.get(leaf)
            if t is not None:
                leaves[leaf] = {"v": raw, "t": float(t)}
    if (
        _last_temperature_c is not None
        and _last_humidity_pct is not None
        and _raw_dht_temp is not None
        and _raw_dht_hum is not None
    ):
        t = _leaf_live_wall("dht") or _restored_wall.get("dht")
        if t is not None:
            leaves["dht"] = {
                "v_temp": _raw_dht_temp,
                "v_hum": _raw_dht_hum,
                "t": float(t),
            }
    # history (copy; prune by wall window)
    now = time.time()
    cutoff = now - POWER_HISTORY_WINDOW_S
    hist = [[float(t), float(w)] for t, w in _power_history if t >= cutoff]
    if len(hist) > POWER_HISTORY_MAXLEN:
        hist = hist[-POWER_HISTORY_MAXLEN:]
    events = list(_events)[-EVENTS_MAXLEN:]
    out: dict = {
        "boot_t": float(_boot_t),
        "leaves": leaves,
        "power_history": hist,
        "events": events,
    }
    from app import energy_today as et

    ed = et.export_for_persist()
    if ed is not None:
        out["energy_day"] = ed
    from app import energy_hours as eh

    hours = eh.export_for_persist()
    if hours is not None:
        out["energy_hours"] = hours
    from app import energy_snapshots as esnap

    snaps = esnap.export_for_persist()
    if snaps is not None:
        out["energy_snapshots"] = snaps
    from app import energy_days as edays

    edays_payload = edays.export_for_persist()
    if edays_payload is not None:
        out["energy_days"] = edays_payload
    from app import power_peak as pp

    peak = pp.export_for_persist()
    if peak is not None:
        out["power_peak"] = peak
    lss = _lssum.export_for_persist()
    if lss is not None:
        out["loadshed_summary"] = lss
    return out


def _parse_float_raw(raw: str) -> float | None:
    try:
        value = float(raw.strip())
    except ValueError:
        return None
    if not math.isfinite(value):
        return None
    return value


def apply_state_payload(data: dict) -> None:
    """Apply a validated envelope. Restored leaves never get _live_at.

    Restore never appends events (loads into the deque only). Device rows still
    do not seed baselines/debounce; sabretooth rows do seed _event_last_state
    for dedupe and close-only; apocalypse stays history-only (v0.70 silent
    baseline on first post-connect message still applies).
    Open restored leaf 'stale' seeds logged-stale so the first LIVE closes with
    'fresh'. Open restored mqtt 'down' seeds down-logged so first SUBACK closes
    with 'up' (dur_s includes API downtime) — v0.72 exception to 'first connect
    is not an up'. A restart while the broker is still down does not log a second
    'down'.
    """
    global _last_power_w, _last_voltage_v, _last_current_a, _last_frequency_hz
    global _last_energy_wh, _last_temperature_c, _last_humidity_pct
    global _raw_dht_temp, _raw_dht_hum
    global _mqtt_down_logged, _mqtt_down_event_t

    leaves = data.get("leaves")
    if isinstance(leaves, dict):
        for leaf, body in leaves.items():
            if leaf not in _TTL_LEAF_KEYS or not isinstance(body, dict):
                log.warning("state: skip bad leaf %r", leaf)
                continue
            t = body.get("t")
            if not isinstance(t, (int, float)) or not math.isfinite(t):
                log.warning("state: skip leaf %s (bad t)", leaf)
                continue
            try:
                if leaf == "dht":
                    vt = body.get("v_temp")
                    vh = body.get("v_hum")
                    if not isinstance(vt, str) or not isinstance(vh, str):
                        log.warning("state: skip dht (bad raw)")
                        continue
                    tf = _parse_float_raw(vt)
                    hf = _parse_float_raw(vh)
                    if tf is None or hf is None:
                        log.warning("state: skip dht (non-numeric)")
                        continue
                    _last_temperature_c = tf
                    _last_humidity_pct = hf
                    _raw_dht_temp = vt
                    _raw_dht_hum = vh
                    _raw_by_leaf["dht"] = None
                    _restored_wall["dht"] = float(t)
                    _restored_raw["dht"] = f"{vt}\0{vh}"
                else:
                    v = body.get("v")
                    if not isinstance(v, str):
                        log.warning("state: skip leaf %s (bad v)", leaf)
                        continue
                    fv = _parse_float_raw(v)
                    if fv is None:
                        log.warning("state: skip leaf %s (non-numeric)", leaf)
                        continue
                    if leaf == "power_w":
                        _last_power_w = fv
                    elif leaf == "voltage_v":
                        _last_voltage_v = fv
                    elif leaf == "current_a":
                        _last_current_a = fv
                    elif leaf == "frequency_hz":
                        _last_frequency_hz = fv
                    elif leaf == "energy_wh":
                        _last_energy_wh = fv
                    _raw_by_leaf[leaf] = v
                    _restored_wall[leaf] = float(t)
                    _restored_raw[leaf] = v
            except Exception as exc:  # noqa: BLE001
                log.warning("state: skip leaf %s (%s)", leaf, type(exc).__name__)
    elif leaves is not None:
        log.warning("state: leaves section dropped (wrong type)")

    hist = data.get("power_history")
    if isinstance(hist, list):
        now = time.time()
        cutoff = now - POWER_HISTORY_WINDOW_S
        _power_history.clear()
        for item in hist:
            try:
                if not isinstance(item, (list, tuple)) or len(item) != 2:
                    continue
                t, w = float(item[0]), float(item[1])
                if not math.isfinite(t) or not math.isfinite(w):
                    continue
                if t >= cutoff:
                    _power_history.append((t, w))
            except (TypeError, ValueError):
                continue
        while len(_power_history) > POWER_HISTORY_MAXLEN:
            _power_history.popleft()
    elif hist is not None:
        log.warning("state: power_history section dropped (wrong type)")

    events = data.get("events")
    if isinstance(events, list):
        _events.clear()
        # Baselines and debounce stay unseeded. v1.57: sabretooth seeds
        # _event_last_state for dedupe and close-only; apocalypse stays history-only.
        device_keys = {"sabretooth", "apocalypse"}
        for item in events:
            if not isinstance(item, dict):
                continue
            key = item.get("key")
            state = item.get("state")
            t = item.get("t")
            if not isinstance(key, str) or not isinstance(state, str):
                continue
            if not isinstance(t, (int, float)) or not math.isfinite(t):
                continue
            ev: dict[str, object] = {"t": float(t), "key": key, "state": state}
            dur = item.get("dur_s")
            # Drop non-finite dur (same as omitting a non-(int,float) dur); do not
            # skip the whole event — required fields already validated above.
            if isinstance(dur, (int, float)) and math.isfinite(dur):
                ev["dur_s"] = int(dur)
            _events.append(ev)
            if key == "sabretooth":
                _event_last_state["sabretooth"] = state
            if key in device_keys:
                continue  # history only
            if key == "mqtt":
                _event_last_state[key] = state
            elif key in _LEAF_KEYS:
                _event_last_state[key] = state
        while len(_events) > EVENTS_MAXLEN:
            _events.popleft()
        # Seed open episodes from newest-first scan
        _seed_open_episodes_from_events()
    elif events is not None:
        log.warning("state: events section dropped (wrong type)")


    ed = data.get("energy_day")
    if ed is not None:
        from app import energy_today as et

        et.import_from_persist(ed)

    ehours = data.get("energy_hours")
    if ehours is not None:
        from app import energy_hours as eh

        eh.import_from_persist(ehours)

    snaps = data.get("energy_snapshots")
    if snaps is not None:
        from app import energy_snapshots as esnap

        esnap.import_from_persist(snaps)

    edays_raw = data.get("energy_days")
    if edays_raw is not None:
        from app import energy_days as edays

        edays.import_from_persist(edays_raw)
    else:
        # No key yet: still try snap backfill into empty ring
        try:
            from app import energy_days as edays

            edays.backfill_from_snapshots()
        except Exception:  # noqa: BLE001
            pass

    peak_raw = data.get("power_peak")
    if peak_raw is not None:
        from app import power_peak as pp

        pp.import_from_persist(peak_raw)

    lss_raw = data.get("loadshed_summary")
    if lss_raw is not None:
        _lssum.import_from_persist(lss_raw, float(time.time()))


def _seed_open_episodes_from_events() -> None:
    """From restored events (oldest→newest in deque), seed open mqtt down / leaf stale."""
    global _mqtt_down_logged, _mqtt_down_event_t
    # Walk oldest to newest
    last_mqtt: tuple[str, float] | None = None
    last_leaf: dict[str, tuple[str, float]] = {}
    for ev in _events:
        key = str(ev["key"])
        state = str(ev["state"])
        t = float(ev["t"])  # type: ignore[arg-type]
        if key == "mqtt" and state in ("down", "up"):
            last_mqtt = (state, t)
        elif key in _LEAF_KEYS and state in ("stale", "fresh"):
            last_leaf[key] = (state, t)
    if last_mqtt is not None and last_mqtt[0] == "down":
        # Open restored down: first SUBACK will log up (v0.72 exception).
        # If broker still down after restart, _mqtt_down_logged blocks a second down.
        _mqtt_down_logged = True
        _mqtt_down_event_t = last_mqtt[1]
        _event_last_state["mqtt"] = "down"
    for key, (state, t) in last_leaf.items():
        if state == "stale":
            # Seed logged-stale so first LIVE closes with fresh. Do NOT seed _live_at.
            _leaf_logged_stale[key] = True
            _leaf_stale_since_wall[key] = t
            _leaf_stale_suppressed[key] = False
            _event_last_state[key] = "stale"


async def state_worker(stop: asyncio.Event) -> None:
    """Persist every SAVE_INTERVAL_S; skip if unchanged. Write errors are soft."""
    from app.state_persist import SAVE_INTERVAL_S, save_payload, state_path

    interval = 0.05 if os.environ.get("MAGNETO_TEST_FAST") else SAVE_INTERVAL_S
    while not stop.is_set():
        try:
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass
            if stop.is_set():
                break
            path = state_path()
            if path is None:
                continue
            async with _lock:
                payload = build_state_payload()
            await save_payload(path, payload)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.warning("state_worker error: %s", exc)


async def save_state_now() -> None:
    """Final flush (clean shutdown)."""
    from app.state_persist import save_payload, state_path

    path = state_path()
    if path is None:
        return
    async with _lock:
        payload = build_state_payload()
    await save_payload(path, payload)


def save_state_now_sync() -> bool:
    """Sync flush for pytest (no running event loop required)."""
    import asyncio
    from app.state_persist import _atomic_write_sync, fingerprint, SCHEMA_VERSION
    from app.state_persist import state_path
    import app.state_persist as sp

    path = state_path()
    if path is None:
        return False
    payload = build_state_payload()
    payload = dict(payload)
    payload["schema_version"] = SCHEMA_VERSION
    payload["saved_at"] = time.time()
    fp = fingerprint(payload)
    if fp == sp._last_saved_fingerprint:
        return False
    text = __import__("json").dumps(payload, separators=(",", ":"))
    try:
        _atomic_write_sync(path, text)
    except Exception as exc:  # noqa: BLE001
        sp._warn_write("state save failed: %s (keeping previous file)", exc)
        return False
    sp._last_saved_fingerprint = fp
    return True


def power_history_snapshot_sync() -> list[tuple[float, float]]:
    now = time.time()
    cutoff = now - POWER_HISTORY_WINDOW_S
    while _power_history and _power_history[0][0] < cutoff:
        _power_history.popleft()
    return list(_power_history)



def load_state_at_boot() -> None:
    """Synchronously load MAGNETO_STATE_PATH before the MQTT worker starts.

    v0.75: if the envelope is rejected (stale saved_at, bad section, …) but the
    file still parses as JSON, restore energy_snapshots alone so bill history
    is not wiped on the next save.
    """
    from app.state_persist import load_raw, peek_json, state_path

    path = state_path()
    if path is None:
        log.info("state persistence disabled (MAGNETO_STATE_PATH unset)")
        return
    data = load_raw(path)
    if data is None:
        raw = peek_json(path)
        if raw is not None and raw.get("schema_version") == 1:
            snaps = raw.get("energy_snapshots")
            if snaps is not None:
                from app import energy_snapshots as esnap

                esnap.import_from_persist(snaps)
                log.warning(
                    "state envelope discarded but energy_snapshots salvaged from %s",
                    path,
                )
        return
    apply_state_payload(data)
    log.info(
        "state restored from %s (leaves=%d history=%d events=%d)",
        path,
        len(data.get("leaves") or {}),
        len(data.get("power_history") or []),
        len(data.get("events") or []),
    )


def reset_for_tests() -> None:
    """Clear in-memory caches (pytest only)."""
    from app import energy_today as et
    from app import energy_hours as eh
    from app import energy_snapshots as esnap
    from app import energy_days as edays
    from app import bill_check as bc

    et.reset_for_tests()
    eh.reset_for_tests()
    esnap.reset_for_tests()
    edays.reset_for_tests()
    bc.reset_for_tests()
    from app import power_peak as pp

    pp.reset_for_tests()
    _lssum.reset_for_tests()
    global _last_power_w, _last_voltage_v, _last_current_a, _last_frequency_hz
    global _last_energy_wh, _last_temperature_c, _last_humidity_pct
    global _last_status, _last_apocalypse_status
    global _raw_dht_temp, _raw_dht_hum
    global _mqtt_down_logged, _mqtt_down_event_t, _link_down_wall, _link_down_since
    global _boot_t, _boot_mono
    _last_power_w = None
    _last_voltage_v = None
    _last_current_a = None
    _last_frequency_hz = None
    _last_energy_wh = None
    _last_temperature_c = None
    _last_humidity_pct = None
    _last_status = None
    _last_apocalypse_status = None
    _raw_dht_temp = None
    _raw_dht_hum = None
    _power_history.clear()
    _events.clear()
    _event_last_state.clear()
    _live_at.clear()
    _live_wall_at.clear()
    for k in _TTL_LEAF_KEYS:
        _raw_by_leaf[k] = None
        _restored_wall[k] = None
        _restored_raw[k] = None
    for k in _LEAF_KEYS:
        _leaf_logged_stale[k] = False
        _leaf_stale_since_wall[k] = None
        _leaf_stale_suppressed[k] = False
        _leaf_ttl_anchor_mono[k] = None
    _mqtt_down_logged = False
    _mqtt_down_event_t = None
    _link_down_wall = None
    _link_down_since = _clock()  # down until connect (same as import)
    for dkey in ("sabretooth", "apocalypse"):
        _device_baseline[dkey] = None
        _device_pending[dkey] = None
        _device_seen_since_connect[dkey] = False
        task = _device_pending_tasks.get(dkey)
        if task is not None and not task.done():
            task.cancel()
        _device_pending_tasks[dkey] = None
    _reject_warn_mono.clear()
    _reject_counts.clear()
    for rid in RELAY_IDS:
        _relay_state[rid] = None
        _relay_last_seen_t[rid] = None
        _relay_from_retained[rid] = False
        _relay_seen_since_connect[rid] = False
        _relay_rejects[rid] = 0
    for k in _box_seen_since_connect:
        _box_seen_since_connect[k] = False
    _relay_reject_warn_mono.clear()
    led_mode.reset_for_tests()
    _boot_t = time.time()
    _boot_mono = time.monotonic()
    _st_link.reset(_boot_mono, _boot_t)  # v1.44: link down until connect, as above
    _live_count.clear()  # v1.50
    _dht_stats.reset(_boot_mono, _boot_t)  # v1.50
    _loadshed_reset()


def inject_live_for_tests(leaf: str, raw: str) -> None:
    """pytest: simulate a live (retain=0) MQTT payload via the real ingest_* path."""
    if leaf == "dht":
        temp_s, hum_s = raw.split(chr(10), 1)
        if not ingest_dht_temperature(temp_s, retain=False):
            return
        if not ingest_dht_humidity(hum_s, retain=False):
            return
        for topic in (DHT_TEMP_TOPIC, DHT_HUM_TOPIC):
            _live_at[topic] = _clock()
            _stamp_live_wall(topic)
        _on_leaf_live("dht")
        return
    applied, snapshot = ingest_numeric_leaf(leaf, raw, retain=False)
    if not applied:
        return
    if snapshot:
        save_state_now_sync()
    topic = _leaf_topics(leaf)[0]
    _live_at[topic] = _clock()
    _stamp_live_wall(topic)
    _on_leaf_live(leaf)


def inject_retain_for_tests(leaf: str, raw: str) -> None:
    """pytest: retained replay via the real ingest_* path (no _live_at)."""
    if leaf == "dht":
        temp_s, hum_s = raw.split(chr(10), 1)
        if not ingest_dht_temperature(temp_s, retain=True):
            return
        if not ingest_dht_humidity(hum_s, retain=True):
            return
        return
    ingest_numeric_leaf(leaf, raw, retain=True)  # retain: no snapshot persist


def mark_link_up_for_tests() -> None:
    """pytest: pretend SUBACKs done (may log mqtt up if open down was seeded)."""
    _mark_link_up()


def events_list_for_tests() -> list[dict[str, object]]:
    return list(_events)
