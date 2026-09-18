"""MQTT subscriber that caches last Mystique power_w."""
from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

import aiomqtt

log = logging.getLogger("magneto_api.mqtt")

POWER_TOPIC = "qe/asteroid-m/mystique/power_w"

_last_power_w: float | None = None
_lock = asyncio.Lock()


def get_last_power_w() -> float | None:
    return _last_power_w


async def _set_power(value: float) -> None:
    global _last_power_w
    async with _lock:
        _last_power_w = value


async def mqtt_worker(stop: asyncio.Event) -> None:
    """Reconnect loop: subscribe to power_w and cache retained + live payloads."""
    host = os.environ.get("MQTT_HOST", "127.0.0.1")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    username = os.environ.get("MQTT_USER") or None
    password = os.environ.get("MQTT_PASSWORD") or None

    while not stop.is_set():
        try:
            log.info("MQTT connecting %s:%s topic=%s", host, port, POWER_TOPIC)
            async with aiomqtt.Client(
                hostname=host,
                port=port,
                username=username,
                password=password,
            ) as client:
                await client.subscribe(POWER_TOPIC, qos=1)
                async for message in client.messages:
                    if stop.is_set():
                        break
                    if message.topic.matches(POWER_TOPIC):
                        raw = message.payload.decode("utf-8", errors="replace").strip()
                        try:
                            value = float(raw)
                        except ValueError:
                            log.warning("ignore non-numeric power_w payload: %r", raw)
                            continue
                        await _set_power(value)
                        log.debug("cached power_w=%s", value)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — reconnect loop
            log.warning("MQTT error: %s; retry in 3s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                pass
