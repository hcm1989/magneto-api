"""v0.78 — reject non-finite Mystique/DHT numerics at MQTT ingest."""
from __future__ import annotations

import json
import logging
import math
import os
import time
from pathlib import Path

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.pop("MAGNETO_STATE_PATH", None)

from app import mqtt_cache as mc
from app import state_persist as sp


@pytest.fixture(autouse=True)
def _reset():
    mc.reset_for_tests()
    sp.reset_fingerprint()
    yield
    mc.reset_for_tests()
    sp.reset_fingerprint()


def test_power_w_nan_does_not_replace_last_good():
    mc.inject_live_for_tests("power_w", "250")
    assert mc.get_last_power_w() == 250.0
    mc.inject_live_for_tests("power_w", "nan")
    assert mc.get_last_power_w() == 250.0


def test_power_w_inf_does_not_replace_last_good():
    mc.inject_live_for_tests("power_w", "100")
    mc.inject_live_for_tests("power_w", "inf")
    assert mc.get_last_power_w() == 100.0


def test_power_w_neg_inf_does_not_replace_last_good():
    mc.inject_live_for_tests("power_w", "100")
    mc.inject_live_for_tests("power_w", "-inf")
    assert mc.get_last_power_w() == 100.0


def test_voltage_current_frequency_nan_rejected():
    mc.inject_live_for_tests("voltage_v", "230")
    mc.inject_live_for_tests("current_a", "1.5")
    mc.inject_live_for_tests("frequency_hz", "50")
    mc.inject_live_for_tests("voltage_v", "nan")
    mc.inject_live_for_tests("current_a", "Infinity")
    mc.inject_live_for_tests("frequency_hz", "-inf")
    assert mc.get_last_voltage_v() == 230.0
    assert mc.get_last_current_a() == 1.5
    assert mc.get_last_frequency_hz() == 50.0


def test_energy_wh_nan_keeps_last_good_in_cache():
    mc.inject_live_for_tests("energy_wh", "150000")
    mc.inject_live_for_tests("energy_wh", "nan")
    assert mc.get_last_energy_wh() == 150000.0


def test_power_history_does_not_append_nan():
    mc.inject_live_for_tests("power_w", "250")
    mc.inject_live_for_tests("power_w", "nan")
    hist = mc.power_history_snapshot_sync()
    assert all(math.isfinite(w) for _, w in hist), hist
    assert len(hist) == 1


def test_live_at_not_stamped_on_rejected_nan():
    mc.inject_live_for_tests("power_w", "250")
    t0 = mc._live_at.get(mc.POWER_TOPIC)
    assert t0 is not None
    time.sleep(0.02)
    mc.inject_live_for_tests("power_w", "nan")
    t1 = mc._live_at.get(mc.POWER_TOPIC)
    assert t1 == t0, "nan must not refresh _live_at"


def test_state_restore_skips_nonfinite_raw():
    mc.apply_state_payload(
        {
            "leaves": {"power_w": {"v": "nan", "t": time.time() - 5}},
            "power_history": [[time.time() - 1, float("nan")]],
            "events": [],
        }
    )
    v = mc.get_last_power_w()
    assert v is None or math.isfinite(v), v
    hist = mc.power_history_snapshot_sync()
    assert all(math.isfinite(w) for _, w in hist), hist


def test_dht_nan_keeps_last_good():
    mc.inject_live_for_tests("dht", "22.5\n45.0")
    assert mc.get_last_dht() == (22.5, 45.0)
    mc.inject_live_for_tests("dht", "nan\n45.0")
    assert mc.get_last_dht() == (22.5, 45.0)
    mc.inject_live_for_tests("dht", "22.5\ninf")
    assert mc.get_last_dht() == (22.5, 45.0)


def test_restore_real_state_json_with_nan_literals(tmp_path, monkeypatch):
    """Load a file written like today\'s json.dumps (NaN/Infinity literals)."""
    path = tmp_path / "state.json"
    now = time.time()
    payload = {
        "schema_version": 1,
        "saved_at": now - 10,
        "boot_t": now - 100,
        "leaves": {
            "power_w": {"v": "250", "t": now - 20},
            "voltage_v": {"v": "nan", "t": now - 20},
        },
        "power_history": [[now - 15, 250.0], [now - 10, float("nan")], [now - 5, float("inf")]],
        "events": [],
    }
    # Default json.dumps writes NaN/Infinity literals (today\'s saver)
    path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    assert "NaN" in path.read_text()
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    data = sp.load_raw(path)
    assert data is not None
    mc.apply_state_payload(data)
    assert mc.get_last_power_w() == 250.0
    assert mc.get_last_voltage_v() is None  # nan leaf skipped
    hist = mc.power_history_snapshot_sync()
    assert all(math.isfinite(w) for _, w in hist), hist
    assert len(hist) == 1 and hist[0][1] == 250.0


def test_reject_rate_limit_and_counter(caplog):
    mc.inject_live_for_tests("power_w", "250")
    with caplog.at_level(logging.WARNING, logger="magneto_api.mqtt"):
        for _ in range(5):
            mc.inject_live_for_tests("power_w", "nan")
    msgs = [r.message for r in caplog.records if "non-finite" in r.message and "power_w" in r.message]
    assert len(msgs) == 1, msgs
    assert mc.nonfinite_reject_count("power_w") == 5
