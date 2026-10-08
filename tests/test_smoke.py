"""v0.71 CI smoke — no broker; MQTT_PORT closed so mqtt_worker retries."""
from __future__ import annotations

import os

import pytest

os.environ["MAGNETO_API_TOKEN"] = os.environ.get(
    "MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret"
)
os.environ["MQTT_HOST"] = os.environ.get("MQTT_HOST", "127.0.0.1")
os.environ["MQTT_PORT"] = os.environ.get("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "15")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from fastapi.testclient import TestClient

from app.main import app

_TOKEN = os.environ["MAGNETO_API_TOKEN"]


@pytest.fixture(scope="module")
def client():
    # One lifespan only — module-level asyncio.Event _stop binds to the first loop.
    with TestClient(app) as c:
        yield c


def test_health_ok(client: TestClient) -> None:
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json().get("status") == "ok"


def test_events_auth_and_empty(client: TestClient) -> None:
    assert client.get("/events").status_code == 401
    r = client.get("/events", headers={"Authorization": f"Bearer {_TOKEN}"})
    assert r.status_code == 503
    assert r.json().get("detail") == "no events yet"


def test_power_history_auth_and_empty(client: TestClient) -> None:
    assert client.get("/telemetry/mystique/power/history").status_code == 401
    r = client.get(
        "/telemetry/mystique/power/history",
        headers={"Authorization": f"Bearer {_TOKEN}"},
    )
    assert r.status_code == 503
    assert r.json().get("detail") == "no power_w history yet"
