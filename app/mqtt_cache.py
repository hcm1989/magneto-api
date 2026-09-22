"""MQTT subscriber that caches Mystique power_w + Sabretooth status/DHT."""
from __future__ import annotations

import asyncio
import logging
import os

import aiomqtt

log = logging.getLogger("magneto_api.mqtt")

POWER_TOPIC = "qe/asteroid-m/mystique/power_w"
STATUS_TOPIC = "qe/asteroid-m/sabretooth/status"
DHT_TEMP_TOPIC = "qe/asteroid-m/sabretooth/dht/temperature"
DHT_HUM_TOPIC = "qe/asteroid-m/sabretooth/dht/humidity"

TOPICS = (POWER_TOPIC, STATUS_TOPIC, DHT_TEMP_TOPIC, DHT_HUM_TOPIC)

_last_power_w: float | None = None
_last_status: str | None = None
_last_temperature_c: float | None = None
_last_humidity_pct: float | None = None
_lock = asyncio.Lock()


def get_last_power_w() -> float | None:
    return _last_power_w


def get_last_sabretooth_status() -> str | None:
    return _last_status


def get_last_dht() -> tuple[float | None, float | None]:
    return _last_temperature_c, _last_humidity_pct


async def _set_power(value: float) -> None:
    global _last_power_w
    async with _lock:
        _last_power_w = value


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
            ) as client:
                for topic in TOPICS:
                    await client.subscribe(topic, qos=1)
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
                        await _set_power(value)
                        log.debug("cached power_w=%s", value)
                    elif topic == STATUS_TOPIC:
                        if raw not in ("online", "offline"):
                            log.warning("ignore bad sabretooth status payload: %r", raw)
                            continue
                        await _set_status(raw)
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
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — reconnect loop
            log.warning("MQTT error: %s; retry in 3s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                pass
