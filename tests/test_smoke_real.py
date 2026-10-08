"""v0.72.1 — real lifespan+workers smoke (no MAGNETO_TEST_FAST).

Isolated via subprocess so module-level FAST flags / _stop from other tests
cannot interfere. Dead MQTT port (MQTT_PORT=1), same shape as v0.71 smoke.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]

_PROBE = r"""
import os
# Explicitly no MAGNETO_TEST_FAST → real mqtt_worker / events_worker / state_worker
os.environ.pop("MAGNETO_TEST_FAST", None)
os.environ["MAGNETO_API_TOKEN"] = os.environ.get(
    "MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret"
)
os.environ["MQTT_HOST"] = "127.0.0.1"
os.environ["MQTT_PORT"] = "1"
# Leave LINK_GRACE / STALE at defaults (v0.71-style)
os.environ.pop("MAGNETO_LINK_GRACE_S", None)
os.environ.pop("MAGNETO_STALE_TTL_S", None)
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient
from app.main import app

token = os.environ["MAGNETO_API_TOKEN"]
with TestClient(app) as c:
    r = c.get("/health")
    assert r.status_code == 200, r.text
    assert r.json().get("status") == "ok"
    assert c.get("/events").status_code == 401
    r = c.get("/events", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 503
    assert r.json().get("detail") == "no events yet"
    assert c.get("/telemetry/mystique/power/history").status_code == 401
    r = c.get(
        "/telemetry/mystique/power/history",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert r.status_code == 503
    assert r.json().get("detail") == "no power_w history yet"
print("real_lifespan_smoke_ok")
"""


def test_real_lifespan_workers_dead_mqtt_port() -> None:
    env = {k: v for k, v in os.environ.items() if k != "MAGNETO_TEST_FAST"}
    env["MAGNETO_API_TOKEN"] = env.get(
        "MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret"
    )
    env["MQTT_HOST"] = "127.0.0.1"
    env["MQTT_PORT"] = "1"
    env.pop("MAGNETO_LINK_GRACE_S", None)
    env.pop("MAGNETO_STALE_TTL_S", None)
    env.pop("MAGNETO_STATE_PATH", None)
    # Fast teardown of mqtt reconnect loop
    # (workers still start; MAGNETO_TEST_FAST stays unset)
    proc = subprocess.run(
        [sys.executable, "-c", _PROBE],
        cwd=str(_REPO),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + "\n" + proc.stderr
    assert "real_lifespan_smoke_ok" in proc.stdout
