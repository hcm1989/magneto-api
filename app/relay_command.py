"""v1.36 (R3): API relay command path. Publishes ONLY to qe/asteroid-m/sabretooth/relay/{01-15}/set
when ENABLE_RELAYS=1. Returns 'sent', never 'confirmed'. KB 00 is excluded. SubscribeOnlyClient
(read path) is untouched. No new MQTT topics.
"""
from __future__ import annotations

import json
import os
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Protocol

from app.mqtt_cache import RELAY_NAMES

# Exact topic the firmware already accepts (sabretooth include/mqtt_contract.h:18-26;
# src/mqtt_relays.cpp:39-62 parseRelayChannel, :65-75 parsePayload, :211-220 handle
# parse/ignore :211-217, enqueue/drop :217-219). Payload ON|OFF only; retain ignored
# (src/mqtt_status.cpp:18-21: onMessage has no retained flag). Head 7602c03; 8b87413 superseded.
SET_PREFIX = "qe/asteroid-m/sabretooth/relay/"
SET_SUFFIX = "/set"
ALLOWED_STATES = frozenset({"ON", "OFF"})
COMMANDABLE_IDS = tuple(f"{n:02d}" for n in range(1, 16))  # 01-15; KB 00 excluded
# Default circuit exclusion: K2 feeds the MAIN ROUTER (Helder schematic). Extra ids via env.
DEFAULT_EXCLUDED = frozenset({"02"})
QOS = 1
RETAIN = False  # broker-side protection; firmware ignores retain (mqtt_status.cpp:18-21)

# Distinct from SubscribeOnlyClient / mqtt_worker identifier (app/mqtt_cache.py).
SUBSCRIBE_CLIENT_ID = "magneto-api"
RELAY_CMD_CLIENT_ID = "magneto-api-relay-cmd"

# Rate limits (v1.26 §3): per channel 1 / 2 s and 10 / min; global 30 / min.
PER_CH_MIN_INTERVAL_S = 2.0
PER_CH_PER_MIN = 10
GLOBAL_PER_MIN = 30


class RelayPublisher(Protocol):
    async def publish_set(self, rid: str, state: str) -> None: ...


@dataclass
class GateDecision:
    ok: bool
    http_status: int
    reason: str
    detail: dict[str, Any]


def relays_enabled() -> bool:
    """ENABLE_RELAYS in /etc/magneto-api.env. Exactly '1' enables; default (missing/other) is off."""
    return os.environ.get("ENABLE_RELAYS", "0").strip() == "1"


def excluded_ids() -> frozenset[str]:
    raw = os.environ.get("MAGNETO_RELAY_EXCLUDE", "").strip()
    if not raw:
        return DEFAULT_EXCLUDED
    return frozenset(x.strip() for x in raw.split(",") if x.strip()) | DEFAULT_EXCLUDED


def set_topic(rid: str) -> str:
    return f"{SET_PREFIX}{rid}{SET_SUFFIX}"


def audit_path() -> Path:
    return Path(os.environ.get("MAGNETO_RELAY_AUDIT_PATH", "/var/log/magneto-api/relay-commands.jsonl"))


class RateLimiter:
    """In-process rate limiter. Not shared across workers; one uvicorn worker is the deploy shape."""

    def __init__(self) -> None:
        self._last: dict[str, float] = {}
        self._ch_hits: dict[str, deque[float]] = {}
        self._global: deque[float] = deque()

    def check(self, rid: str, now: float) -> str | None:
        last = self._last.get(rid)
        if last is not None and now - last < PER_CH_MIN_INTERVAL_S:
            return "rate_limited_interval"
        ch = self._ch_hits.setdefault(rid, deque())
        while ch and now - ch[0] > 60.0:
            ch.popleft()
        if len(ch) >= PER_CH_PER_MIN:
            return "rate_limited_channel"
        while self._global and now - self._global[0] > 60.0:
            self._global.popleft()
        if len(self._global) >= GLOBAL_PER_MIN:
            return "rate_limited_global"
        return None

    def record(self, rid: str, now: float) -> None:
        self._last[rid] = now
        self._ch_hits.setdefault(rid, deque()).append(now)
        self._global.append(now)


_limiter = RateLimiter()


def reset_for_tests() -> None:
    global _limiter
    _limiter = RateLimiter()


def append_audit(entry: dict[str, Any]) -> None:
    """Append-only JSONL. No tokens, no passwords. Best-effort; never raises into the request."""
    try:
        path = audit_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(entry, separators=(",", ":"), ensure_ascii=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def gate(
    rid: str,
    state: str,
    *,
    snapshot: dict[str, Any],
    now: float | None = None,
    enabled: bool | None = None,
) -> GateDecision:
    """Pure gates. Does not publish. Does not mutate rate-limit state on refusal except check."""
    now = time.time() if now is None else now
    enabled = relays_enabled() if enabled is None else enabled
    name = RELAY_NAMES.get(rid, rid)
    base = {"id": rid, "name": name, "state": state, "echo_only_arming_unconfirmed": True}

    if not enabled:
        return GateDecision(False, 503, "relays_disabled", {**base, "result": "refused"})
    if rid == "00" or rid not in COMMANDABLE_IDS:
        return GateDecision(False, 404, "unknown_or_excluded_id", {**base, "result": "refused"})
    if rid in excluded_ids():
        return GateDecision(False, 403, "circuit_excluded", {**base, "result": "refused"})
    if state not in ALLOWED_STATES:
        return GateDecision(False, 422, "invalid_state", {**base, "result": "refused"})

    status = snapshot.get("status")
    link_down = bool(snapshot.get("status_link_down"))
    box = snapshot.get("box_mode") or {}
    mode = box.get("mode")
    box_stale = bool(box.get("stale"))

    if link_down or status != "online":
        return GateDecision(
            False, 504, "link_down_or_offline",
            {**base, "result": "refused", "status": status, "status_link_down": link_down},
        )
    if box_stale or mode in (None, "unknown", "invalid", "manual"):
        # Panel hand switch (manual) overrides everything; invalid/unknown/stale refuse.
        return GateDecision(
            False, 409, "box_mode_blocks",
            {**base, "result": "refused", "box_mode": mode, "box_stale": box_stale},
        )
    # mode == "auto" and not stale, status online, link up.
    # echo_only_arming_unconfirmed is always true today (API cannot see serial). We still allow
    # the publish when ENABLE_RELAYS=1: per-boot attestation Helder saw 'LIVE relays 00-15 armed'
    # (mqtt_relays.cpp:182) on the board currently running after the latest flash/reboot.
    # Response is always result=sent, never confirmed. Echo alone != coil moved (dry-run).
    limited = _limiter.check(rid, now)
    if limited:
        return GateDecision(False, 429, limited, {**base, "result": "refused", "box_mode": mode})

    return GateDecision(
        True, 200, "ok",
        {
            **base,
            "result": "sent",
            "box_mode": mode,
            "topic": set_topic(rid),
            "qos": QOS,
            "retain": RETAIN,
        },
    )


async def command_relay(
    rid: str,
    state: str,
    *,
    snapshot: dict[str, Any],
    publisher: RelayPublisher,
    source: str = "http",
    now: float | None = None,
) -> tuple[int, dict[str, Any]]:
    """Gate + (on ok) publish + audit. Never returns result='confirmed'."""
    now = time.time() if now is None else now
    decision = gate(rid, state, snapshot=snapshot, now=now)
    body = dict(decision.detail)
    body["reason"] = decision.reason
    if not decision.ok:
        append_audit({
            "t": now, "source": source, "id": rid, "name": body.get("name"),
            "target": state, "result": "refused", "reason": decision.reason,
            "echo_only_arming_unconfirmed": True, "published": False,
        })
        return decision.http_status, body

    # Publish only after every gate passed and ENABLE_RELAYS was checked inside gate.
    await publisher.publish_set(rid, state)
    _limiter.record(rid, now)
    append_audit({
        "t": now, "source": source, "id": rid, "name": body.get("name"),
        "target": state, "result": "sent", "reason": "ok",
        "echo_only_arming_unconfirmed": True, "published": True,
        "topic": set_topic(rid), "qos": QOS, "retain": RETAIN,
        "box_mode": body.get("box_mode"),
    })
    return 200, body


class RecordingPublisher:
    """Test double: records exact publishes; never talks to a broker."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def publish_set(self, rid: str, state: str) -> None:
        if rid not in COMMANDABLE_IDS or state not in ALLOWED_STATES:
            raise ValueError(f"RecordingPublisher refused {rid!r} {state!r}")
        self.calls.append({
            "topic": set_topic(rid), "payload": state, "qos": QOS, "retain": RETAIN, "id": rid,
        })


def relay_publisher_client_kwargs() -> dict[str, object]:
    """aiomqtt.Client kwargs for the one-shot command publisher.

    Distinct identifier from SubscribeOnlyClient (SUBSCRIBE_CLIENT_ID), clean_session True,
    and no Will. Tested; mutation that reuses the subscriber id must be killed.
    """
    if RELAY_CMD_CLIENT_ID == SUBSCRIBE_CLIENT_ID:
        raise ValueError("relay command client id must differ from subscribe client id")
    return {
        "hostname": os.environ.get("MQTT_HOST", "127.0.0.1"),
        "port": int(os.environ.get("MQTT_PORT", "1883")),
        "username": os.environ.get("MQTT_USER") or None,
        "password": os.environ.get("MQTT_PASSWORD") or None,
        "identifier": RELAY_CMD_CLIENT_ID,
        "clean_session": True,
        "keepalive": 10,
        # will deliberately omitted — no Last Will on the command path
    }


class AioMqttRelayPublisher:
    """One-shot connect + publish via aiomqtt. Used only when ENABLE_RELAYS=1 and gates passed."""

    def __init__(self) -> None:
        self._kwargs = relay_publisher_client_kwargs()

    async def publish_set(self, rid: str, state: str) -> None:
        import aiomqtt

        if rid not in COMMANDABLE_IDS or state not in ALLOWED_STATES:
            raise ValueError("refused")
        topic = set_topic(rid)
        # Last Will omitted on purpose (see relay_publisher_client_kwargs).
        async with aiomqtt.Client(**self._kwargs) as client:
            await client.publish(topic, payload=state.encode("utf-8"), qos=QOS, retain=RETAIN)


_publisher: RelayPublisher | None = None


def get_publisher() -> RelayPublisher:
    global _publisher
    if _publisher is None:
        _publisher = AioMqttRelayPublisher()
    return _publisher


def set_publisher_for_tests(p: RelayPublisher | None) -> None:
    global _publisher
    _publisher = p
