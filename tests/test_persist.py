"""v0.72 state persistence — MQTT_PORT=1, temp MAGNETO_STATE_PATH."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path

import pytest

# Env before app import (same pattern as test_smoke).
os.environ["MAGNETO_API_TOKEN"] = os.environ.get(
    "MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret"
)
os.environ["MQTT_HOST"] = os.environ.get("MQTT_HOST", "127.0.0.1")
os.environ["MQTT_PORT"] = os.environ.get("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")  # exercise TTL/restored, not link-504
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ["MAGNETO_TEST_FAST"] = "1"

from fastapi.testclient import TestClient

from app import mqtt_cache as mc
from app.main import app
from app.state_persist import load_raw, save_payload, state_path

_TOKEN = os.environ["MAGNETO_API_TOKEN"]
_AUTH = {"Authorization": f"Bearer {_TOKEN}"}


@pytest.fixture()
def state_dir(tmp_path, monkeypatch):
    p = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(p))
    from app.state_persist import reset_fingerprint

    reset_fingerprint()
    mc.reset_for_tests()
    yield p
    mc.reset_for_tests()
    reset_fingerprint()


@pytest.fixture(scope="module")
def client():
    # One lifespan for all HTTP tests (avoids slow mqtt reconnect teardown).
    with TestClient(app) as c:
        yield c


def test_round_trip(state_dir):
    mc.reset_for_tests()
    t0 = time.time() - 10
    mc.inject_live_for_tests("power_w", "42.5")
    # force wall age for save
    mc._live_wall_at[mc.POWER_TOPIC] = t0
    mc._events.append({"t": t0, "key": "mqtt", "state": "up", "dur_s": 3})
    mc.save_state_now_sync()
    assert state_dir.is_file()
    assert state_dir.stat().st_mode & 0o777 == 0o600
    mc.reset_for_tests()
    assert mc.get_last_power_w() is None
    mc.load_state_at_boot()
    assert mc.get_last_power_w() == pytest.approx(42.5)
    assert mc.restored_wall_age_s("power_w") is not None
    assert mc.POWER_TOPIC not in mc._live_at


def test_corrupt_file_empty_warning(state_dir, caplog):
    state_dir.write_text("garbage{{{", encoding="utf-8")
    mc.reset_for_tests()
    with caplog.at_level(logging.WARNING, logger="magneto_api.state"):
        mc.load_state_at_boot()
    assert mc.get_last_power_w() is None
    assert any("corrupt" in r.message for r in caplog.records)


def test_future_and_old_discarded(state_dir, caplog):
    now = time.time()
    for saved, needle in ((now + 3600, "future"), (now - 25 * 3600, "24 h")):
        state_dir.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "saved_at": saved,
                    "leaves": {"power_w": {"v": "1", "t": now}},
                    "power_history": [],
                    "events": [],
                }
            ),
            encoding="utf-8",
        )
        mc.reset_for_tests()
        with caplog.at_level(logging.WARNING, logger="magneto_api.state"):
            mc.load_state_at_boot()
        assert mc.get_last_power_w() is None
        assert any(needle in r.message for r in caplog.records)
        caplog.clear()


def test_restored_leaf_504_never_200(state_dir, client):
    now = time.time()
    payload = {
        "schema_version": 1,
        "saved_at": now,
        "leaves": {
            "power_w": {"v": "100.0", "t": now - 45},
            "voltage_v": {"v": "230.0", "t": now - 40},
            "current_a": {"v": "1.0", "t": now - 40},
            "frequency_hz": {"v": "50.0", "t": now - 40},
            "energy_wh": {"v": "1000.0", "t": now - 40},
        },
        "power_history": [[now - 100, 90.0], [now - 45, 100.0]],
        "events": [],
    }
    state_dir.write_text(json.dumps(payload), encoding="utf-8")
    mc.reset_for_tests()
    mc.load_state_at_boot()
    for path, leaf in (
        ("/telemetry/mystique/power", "power_w"),
        ("/telemetry/mystique/voltage", "voltage_v"),
        ("/telemetry/mystique/current", "current_a"),
        ("/telemetry/mystique/frequency", "frequency_hz"),
        ("/telemetry/mystique/energy", "energy_wh"),
    ):
        r = client.get(path, headers=_AUTH)
        assert r.status_code == 504, path
        detail = r.json()["detail"]
        assert detail.startswith(f"{leaf} stale: restored, last update ")
        assert "s ago" in detail
        assert r.status_code != 200


def test_restore_adds_zero_events(state_dir):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "1", "t": now - 10}},
                "power_history": [],
                "events": [{"t": now - 50, "key": "mqtt", "state": "up"}],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    before = len(mc.events_list_for_tests())
    mc.load_state_at_boot()
    # Loaded history events only — no newly appended transition from restore itself
    ev = mc.events_list_for_tests()
    assert len(ev) == 1
    assert ev[0]["key"] == "mqtt" and ev[0]["state"] == "up"
    assert before == 0


def test_restored_plus_live_200(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "10", "t": now - 60}},
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    assert client.get("/telemetry/mystique/power", headers=_AUTH).status_code == 504
    mc.inject_live_for_tests("power_w", "11.5")
    r = client.get("/telemetry/mystique/power", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["power_w"] == pytest.approx(11.5)


def test_retain_equal_keeps_restored_age(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "10.0", "t": now - 90}},
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    mc.inject_retain_for_tests("power_w", "10.0")  # equal raw
    r = client.get("/telemetry/mystique/power", headers=_AUTH)
    assert r.status_code == 504
    assert "restored, last update" in r.json()["detail"]


def test_retain_different_age_unknown(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "10.0", "t": now - 90}},
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    mc.inject_retain_for_tests("power_w", "11.0")  # different raw string
    r = client.get("/telemetry/mystique/power", headers=_AUTH)
    assert r.status_code == 504
    assert "retained value, age unknown" in r.json()["detail"]


def test_dht_both_must_match(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {
                    "dht": {"v_temp": "21.0", "v_hum": "50.0", "t": now - 70}
                },
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    # Only temp matches → clear
    mc.inject_retain_for_tests("dht", "21.0\n51.0")
    r = client.get("/telemetry/sabretooth/dht", headers=_AUTH)
    assert r.status_code == 504
    assert "retained value, age unknown" in r.json()["detail"]
    # Reload and both match
    mc.reset_for_tests()
    mc.load_state_at_boot()
    mc.inject_retain_for_tests("dht", "21.0\n50.0")
    r = client.get("/telemetry/sabretooth/dht", headers=_AUTH)
    assert r.status_code == 504
    assert "restored, last update" in r.json()["detail"]


def test_history_and_event_pruning(state_dir):
    now = time.time()
    old_t = now - 4000
    hist = [[old_t, 1.0], [now - 10, 2.0]]
    events = [{"t": now - i, "key": "mqtt", "state": "up"} for i in range(250)]
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {},
                "power_history": hist,
                "events": events,
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    snap = mc.power_history_snapshot_sync()
    assert all(t >= now - 3600 for t, _ in snap)
    assert len(mc.events_list_for_tests()) <= 200


def test_write_failure_readonly_dir(tmp_path, monkeypatch, caplog):
    ro = tmp_path / "ro"
    ro.mkdir()
    # file path inside read-only directory
    target = ro / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(target))
    import app.state_persist as sp
    from app.state_persist import reset_fingerprint

    # Isolation: reset_fingerprint clears fingerprint + write-warn rate limit
    # (_last_write_warn_mono → None so the next failure always logs).
    reset_fingerprint()
    mc.reset_for_tests()
    mc.inject_live_for_tests("power_w", "1")
    # Deterministic IO failure (chmod alone is OS-dependent). Still exercises
    # save_state_now_sync → _warn_write("state save failed: ...").
    def _boom(path, text):
        raise PermissionError("read-only test inject")

    monkeypatch.setattr(sp, "_atomic_write_sync", _boom)
    os.chmod(ro, 0o550)
    try:
        with caplog.at_level(logging.WARNING, logger="magneto_api.state"):
            saved = mc.save_state_now_sync()
        assert saved is False
        assert any(
            "save failed" in r.message for r in caplog.records
        ), [r.message for r in caplog.records]
        # still serving from memory
        assert mc.get_last_power_w() == pytest.approx(1.0)
        assert not target.exists()
    finally:
        os.chmod(ro, 0o755)


def test_first_save_failure_warns_under_young_monotonic(tmp_path, monkeypatch, caplog):
    """Product fix: None sentinel — first failure logs even when monotonic < 60.

    Does NOT call reset_fingerprint; starts from module default (None after fix,
    was 0.0 which swallowed the warn when monotonic()==5.0).
    """
    import app.state_persist as sp

    # Fresh module-level state as after import (no reset helper).
    sp._last_write_warn_mono = None
    sp._last_saved_fingerprint = None
    monkeypatch.setattr(sp.time, "monotonic", lambda: 5.0)

    target = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(target))
    mc.reset_for_tests()
    mc.inject_live_for_tests("power_w", "1")

    def _boom(path, text):
        raise PermissionError("read-only test inject")

    monkeypatch.setattr(sp, "_atomic_write_sync", _boom)
    with caplog.at_level(logging.WARNING, logger="magneto_api.state"):
        saved = mc.save_state_now_sync()
    assert saved is False
    assert any(
        "save failed" in r.message for r in caplog.records
    ), [r.message for r in caplog.records]
    # Second failure within 60s (same mono 5.0) is rate-limited
    caplog.clear()
    sp._last_saved_fingerprint = None
    with caplog.at_level(logging.WARNING, logger="magneto_api.state"):
        assert mc.save_state_now_sync() is False
    assert not any("save failed" in r.message for r in caplog.records)
    # Restore module warn state for later tests (monkeypatch undoes monotonic).
    sp._last_write_warn_mono = None


def test_negative_age_clamped(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "1", "t": now + 30}},  # future leaf t
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    assert mc.restored_wall_age_s("power_w") == 0.0
    r = client.get("/telemetry/mystique/power", headers=_AUTH)
    assert r.status_code == 504
    assert "restored, last update 0 s ago" in r.json()["detail"]


def test_restored_open_mqtt_down_no_second_down(state_dir):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {},
                "power_history": [],
                "events": [{"t": now - 100, "key": "mqtt", "state": "down"}],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    # Simulate still-down after restart: keep link down, grace check
    os.environ["MAGNETO_LINK_GRACE_S"] = "15"
    try:
        mc.load_state_at_boot()
        assert mc._mqtt_down_logged is True
        n_before = sum(1 for e in mc.events_list_for_tests() if e.get("state") == "down")
        # Force grace elapsed
        mc._link_down_since = mc._clock() - 20
        mc._link_down_wall = now - 20
        mc._check_mqtt_grace()
        n_after = sum(1 for e in mc.events_list_for_tests() if e.get("state") == "down")
        assert n_after == n_before == 1
    finally:
        os.environ["MAGNETO_LINK_GRACE_S"] = "0"


def test_restored_open_stale_closes_fresh_on_live(state_dir):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "1", "t": now - 120}},
                "power_history": [],
                "events": [{"t": now - 90, "key": "power_w", "state": "stale"}],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    assert mc._leaf_logged_stale["power_w"] is True
    mc.mark_link_up_for_tests()  # live path suppresses during link-down
    mc.inject_live_for_tests("power_w", "2")
    states = [e["state"] for e in mc.events_list_for_tests() if e["key"] == "power_w"]
    assert "stale" in states
    assert "fresh" in states


def test_now_w_null_after_restore_no_live(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "10", "t": now - 60}},
                "power_history": [[now - 100, 9.0], [now - 60, 10.0]],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    r = client.get("/telemetry/mystique/power/history", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["now_w"] is None
    assert len(body["samples"]) >= 1
    assert body["min_w"] == pytest.approx(9.0)
    assert body["max_w"] == pytest.approx(10.0)


def test_now_w_number_after_live(state_dir, client):
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "10", "t": now - 60}},
                "power_history": [[now - 100, 9.0], [now - 60, 10.0]],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    mc.load_state_at_boot()
    mc.inject_live_for_tests("power_w", "12.5")
    r = client.get("/telemetry/mystique/power/history", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["now_w"] == pytest.approx(12.5)
    assert any(abs(w - 12.5) < 1e-6 for _, w in body["samples"])
