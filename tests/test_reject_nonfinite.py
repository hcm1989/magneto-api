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


# --- Benje follow-up: worker save path, restore t/dur, warning text --------------

class _Msg:
    def __init__(self, topic: str, payload: str, retain: bool = False):
        self.topic = topic
        self.payload = payload.encode()
        self.retain = retain


def _make_client(msgs, stop):
    class FakeClient:
        def __init__(self, **kw):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def subscribe(self, *a, **k):
            pass

        @property
        def messages(self):
            async def gen():
                import asyncio

                for m in msgs:
                    yield m
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    return FakeClient


def _run_worker(monkeypatch, msgs, *, ticker: bool = False):
    import asyncio

    stop = asyncio.Event()
    monkeypatch.setattr(mc.aiomqtt, "Client", _make_client(msgs, stop))
    lags: list[float] = []

    async def tick():
        while not stop.is_set():
            t0 = time.perf_counter()
            await asyncio.sleep(0.005)
            lags.append(time.perf_counter() - t0)

    async def main():
        tasks = [asyncio.create_task(mc.mqtt_worker(stop))]
        if ticker:
            tasks.append(asyncio.create_task(tick()))
        await asyncio.wait_for(asyncio.gather(*tasks), 10)

    asyncio.run(main())
    return lags


def test_worker_energy_snapshot_save_does_not_block_loop(monkeypatch, tmp_path):
    """Live energy_wh snapshot must await save_state_now (to_thread), not sync-fsync."""
    import app.energy_today as et
    import app.energy_snapshots as es

    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    mc.reset_for_tests()
    sp.reset_fingerprint()
    monkeypatch.setattr(et, "on_live_energy", lambda v, *a, **k: True)

    def _snap(v, *a, **k):
        # Mimic real on_live_energy: return True and request persist.
        es._persist_requested = True
        return True

    monkeypatch.setattr(es, "on_live_energy", _snap)
    real = sp._atomic_write_sync

    def slow(path, text):
        time.sleep(0.3)
        real(path, text)

    monkeypatch.setattr(sp, "_atomic_write_sync", slow)
    P = "qe/asteroid-m/mystique/"
    lags = _run_worker(
        monkeypatch,
        [_Msg(P + "power_w", "1")] * 3
        + [_Msg(P + "energy_wh", "150000")]
        + [_Msg(P + "power_w", "2")] * 30,
        ticker=True,
    )
    assert state.exists(), "snapshot save must still write state.json"
    assert lags, "ticker must have sampled"
    assert max(lags) < 0.1, f"event loop blocked {max(lags):.3f}s by state save in worker"


def test_restore_skips_nonfinite_leaf_t_and_event_t(tmp_path, monkeypatch):
    """NaN/inf leaf t or event t must not poison age or the next save."""
    now = time.time()
    path = tmp_path / "state.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {
                    "power_w": {"v": "250", "t": float("nan")},
                    "voltage_v": {"v": "230", "t": float("inf")},
                    "current_a": {"v": "1.5", "t": now - 5},
                },
                "power_history": [],
                "events": [
                    {
                        "t": float("nan"),
                        "key": "power_w",
                        "state": "stale",
                        "dur_s": 5,
                    },
                    {
                        "t": now - 3,
                        "key": "mqtt",
                        "state": "up",
                        "dur_s": 1,
                    },
                ],
            },
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    assert "NaN" in path.read_text()
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    mc.load_state_at_boot()
    assert mc.get_last_power_w() is None
    assert mc.get_last_voltage_v() is None
    assert mc.get_last_current_a() == 1.5
    assert mc._restored_wall.get("power_w") is None
    assert mc._restored_wall.get("voltage_v") is None
    assert mc._restored_wall.get("current_a") == pytest.approx(now - 5, abs=1)
    keys = [e["key"] for e in mc._events]
    assert "power_w" not in keys
    assert "mqtt" in keys
    text = json.dumps(mc.build_state_payload(), allow_nan=False)  # must be JSON-safe
    assert "NaN" not in text and "Infinity" not in text


@pytest.mark.parametrize("dur", [float("inf"), float("nan")])
def test_restore_event_dur_nonfinite_from_disk(tmp_path, monkeypatch, dur):
    """Non-finite dur_s must not crash boot; drop dur, keep the event."""
    now = time.time()
    path = tmp_path / "state.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {},
                "power_history": [],
                "events": [
                    {
                        "t": now - 5,
                        "key": "power_w",
                        "state": "fresh",
                        "dur_s": dur,
                    }
                ],
            },
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    mc.load_state_at_boot()  # must not raise
    assert len(mc._events) == 1
    assert mc._events[0]["key"] == "power_w"
    assert "dur_s" not in mc._events[0]


def test_uvicorn_survives_nonfinite_event_dur(tmp_path, monkeypatch):
    """Real uvicorn lifespan must stay up when state.json has dur_s=Infinity."""
    import subprocess
    import sys
    import urllib.request

    now = time.time()
    path = tmp_path / "state.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {},
                "power_history": [],
                "events": [
                    {
                        "t": now - 5,
                        "key": "power_w",
                        "state": "fresh",
                        "dur_s": float("inf"),
                    }
                ],
            },
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    env = {
        **os.environ,
        "MAGNETO_API_TOKEN": "ci-dummy-token-not-a-secret",
        "MAGNETO_STATE_PATH": str(path),
        "MAGNETO_TEST_FAST": "1",
        "MQTT_HOST": "127.0.0.1",
        "MQTT_PORT": "1",  # closed — worker retries, no broker needed
        "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
    }
    # pick a free port
    import socket

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    logf = tmp_path / "uv.log"
    with open(logf, "w") as lf:
        pr = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "warning",
            ],
            cwd=str(Path(__file__).resolve().parents[1]),
            env=env,
            stdout=lf,
            stderr=subprocess.STDOUT,
        )
    try:
        ok = False
        for _ in range(50):
            if pr.poll() is not None:
                break
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/health", timeout=0.5
                ) as r:
                    if r.status == 200:
                        ok = True
                        break
            except Exception:
                time.sleep(0.1)
        assert pr.poll() is None, f"uvicorn exited early: {logf.read_text()[-800:]}"
        assert ok, f"health never 200: {logf.read_text()[-800:]}"
    finally:
        pr.terminate()
        try:
            pr.wait(5)
        except subprocess.TimeoutExpired:
            pr.kill()


def test_non_numeric_warning_texts_match_base(caplog):
    """Log greps rely on base 3fde9e2 wording (DHT has no 'payload' word)."""
    with caplog.at_level(logging.WARNING, logger="magneto_api.mqtt"):
        mc.inject_live_for_tests("power_w", "abc")
        mc.inject_live_for_tests("voltage_v", "x")
        mc.inject_live_for_tests("current_a", "x")
        mc.inject_live_for_tests("frequency_hz", "x")
        mc.inject_live_for_tests("energy_wh", "x")
        mc.inject_live_for_tests("dht", "nope\n45")
        mc.inject_live_for_tests("dht", "22.5\nnope")
    msgs = [r.getMessage() for r in caplog.records]
    assert any(m == "ignore non-numeric power_w payload: 'abc'" for m in msgs), msgs
    assert any(m == "ignore non-numeric voltage_v payload: 'x'" for m in msgs), msgs
    assert any(m == "ignore non-numeric current_a payload: 'x'" for m in msgs), msgs
    assert any(m == "ignore non-numeric frequency_hz payload: 'x'" for m in msgs), msgs
    assert any(m == "ignore non-numeric energy_wh payload: 'x'" for m in msgs), msgs
    assert any(m == "ignore non-numeric dht temperature: 'nope'" for m in msgs), msgs
    assert any(m == "ignore non-numeric dht humidity: 'nope'" for m in msgs), msgs
