"""Magneto FastAPI gateway — Mystique power + Sabretooth status/DHT.

Architecture: asteroid-m@ceabf2b (clients → FastAPI → HA/MQTT).
v0.11: GET /health; GET /telemetry/mystique/power from retained MQTT power_w.
v0.16: GET /telemetry/sabretooth/status; GET /telemetry/sabretooth/dht
       (cites 3141b0b status, a9bf6e1 DHT; freeze context 44702c4).
"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, status

from app.auth import require_bearer_token
from app.mqtt_cache import (
    get_last_dht,
    get_last_power_w,
    get_last_sabretooth_status,
    mqtt_worker,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("magneto_api")

_stop = asyncio.Event()
_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _task
    _stop.clear()
    _task = asyncio.create_task(mqtt_worker(_stop), name="mqtt_worker")
    log.info("magneto-api started")
    yield
    _stop.set()
    if _task is not None:
        _task.cancel()
        try:
            await _task
        except asyncio.CancelledError:
            pass
    log.info("magneto-api stopped")


app = FastAPI(title="magneto-api", version="0.16.0", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/telemetry/mystique/power")
async def mystique_power(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    value = get_last_power_w()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power_w yet",
        )
    return {"power_w": value}


@app.get("/telemetry/sabretooth/status")
async def sabretooth_status(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sabretooth_status()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sabretooth status yet",
        )
    return {"status": value}


@app.get("/telemetry/sabretooth/dht")
async def sabretooth_dht(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    temperature_c, humidity_pct = get_last_dht()
    if temperature_c is None or humidity_pct is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no dht yet",
        )
    return {"temperature_c": temperature_c, "humidity_pct": humidity_pct}
