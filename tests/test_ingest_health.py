"""v0.82 — GET /telemetry/mystique/ingest health counters.

Fail-on-main at d11aa1d: route 404 or counters absent (behavioural).
Increments only via real ingest_* / mqtt_worker paths (v0.78 lesson).
"""
from __future__ import annotations

from pathlib import Path

import asyncio
import os
import time

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient

from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

_AUTH = {"Authorization": "Bearer ci-dummy-token-not-a-secret"}
P = "qe/asteroid-m/mystique/"
DHT_T = "qe/asteroid-m/sabretooth/dht/temperature"
DHT_H = "qe/asteroid-m/sabretooth/dht/humidity"
ONGRID = "6288000"
OFFGRID = "6288231"


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    mc.reset_for_tests()
    et.reset_for_tests()
    sp.reset_fingerprint()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    et.reset_for_tests()
    et.set_wall_time_for_tests(None)


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def _get(client):
    r = client.get("/telemetry/mystique/ingest", headers=_AUTH)
    assert r.status_code == 200, r.text
    return r.json()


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
                for m in msgs:
                    yield m
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    return FakeClient


def _run_worker(monkeypatch, msgs, *, ticker: bool = False):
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
        await asyncio.wait_for(asyncio.gather(*tasks), 15)

    asyncio.run(main())
    return lags


class _Clock:
    def __init__(self, t: float):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t

    def set(self, t: float) -> None:
        self.t = float(t)

    def add(self, s: float) -> None:
        self.t += float(s)


def _lisbon_epoch(y, m, d, hh=0, mm=0, ss=0) -> float:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    return datetime(y, m, d, hh, mm, ss, tzinfo=ZoneInfo("Europe/Lisbon")).timestamp()


# --- route / shape / version -------------------------------------------------

def test_ingest_route_exists_and_requires_bearer(client):
    assert client.get("/telemetry/mystique/ingest").status_code == 401
    body = _get(client)
    assert "boot_t" in body and "uptime_s" in body
    assert body["uptime_s"] >= 0
    assert set(body["nonfinite_rejects"]) >= {
        "power_w",
        "voltage_v",
        "current_a",
        "frequency_hz",
        "energy_wh",
        "dht_temperature_c",
        "dht_humidity_pct",
    }
    assert "live_age_s" in body
    assert "fine_seen" in body
    assert "last_absorb" in body
    assert "coarse_hold" in body
    assert "rebaseline" in body
    # no raw payloads / secrets
    blob = str(body)
    assert "ci-dummy" not in blob
    assert "\n" not in blob  # dht raw would be multiline


def test_uptime_s_uses_monotonic_not_wall(client, monkeypatch):
    """Pi NTP wall jump must not inflate uptime_s (boot_t stays wall)."""
    body0 = _get(client)
    boot0 = body0["boot_t"]
    up0 = body0["uptime_s"]
    real_time = __import__("time").time
    monkeypatch.setattr(
        "app.mqtt_cache.time.time", lambda: real_time() + 3600.0
    )
    # Also patch module-level time.time used if rebound — snapshot imports time from module
    import app.mqtt_cache as mcmod
    monkeypatch.setattr(mcmod.time, "time", lambda: real_time() + 3600.0)
    body1 = _get(client)
    assert body1["boot_t"] == boot0
    # uptime must not jump by ~3600s
    assert abs(body1["uptime_s"] - up0) < 2.0, (up0, body1["uptime_s"])


def test_openapi_version_082(client):
    r = client.get("/openapi.json", headers=_AUTH)
    assert r.json()["info"]["version"] == app.version


# --- inject-path counters ----------------------------------------------------

def test_nonfinite_power_increments_via_inject(client):
    mc.inject_live_for_tests("power_w", "250")
    mc.inject_live_for_tests("power_w", "nan")
    body = _get(client)
    assert body["nonfinite_rejects"]["power_w"] == 1
    assert mc.get_last_power_w() == 250.0


def test_nonfinite_dht_increments_via_inject(client):
    mc.inject_live_for_tests("dht", "22.5\n45.0")
    mc.inject_live_for_tests("dht", "nan\n45.0")
    mc.inject_live_for_tests("dht", "22.5\ninf")
    body = _get(client)
    assert body["nonfinite_rejects"]["dht_temperature_c"] == 1
    assert body["nonfinite_rejects"]["dht_humidity_pct"] == 1


def test_absorb_recorded_via_inject(client):
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 30)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    body = _get(client)
    assert body["fine_seen"] is True
    absb = body["last_absorb"]
    assert absb is not None
    assert absb["absorbed"] is True
    assert absb["step_wh"] == 231
    assert absb["gap_s"] == pytest.approx(30.0)
    assert absb["t"] == pytest.approx(t0 + 30)


def test_absorb_gap_over_5min_records_real_step_not_absorbed(client):
    """Finding: pre-fix recorded step_wh=0 when gap>5min; must record real Δ as consumption."""
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 5 * 60 + 1)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    body = _get(client)
    absb = body["last_absorb"]
    assert absb is not None
    assert absb["absorbed"] is False
    assert absb["step_wh"] == 231  # real consumption step, not 0
    assert absb["gap_s"] == pytest.approx(5 * 60 + 1)


def test_coarse_hold_messages_and_episodes_via_inject(client):
    t0 = 1_700_000_000.0
    clock = _Clock(t0)
    et.set_wall_time_for_tests(clock)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    clock.add(30)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    clock.add(60)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 500))  # fine climb
    # N held coarse messages → messages=N, episodes=1
    for _ in range(5):
        clock.add(10)
        mc.inject_live_for_tests("energy_wh", ONGRID)
    body = _get(client)
    assert body["coarse_hold"]["messages"] == 5
    assert body["coarse_hold"]["episodes"] == 1
    assert body["coarse_hold"]["last_t"] == pytest.approx(clock.t)
    # fine breaks streak, then hold again → episodes=2
    clock.add(10)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 600))
    clock.add(10)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    body = _get(client)
    assert body["coarse_hold"]["messages"] == 6
    assert body["coarse_hold"]["episodes"] == 2


def test_rebaseline_decrease_via_inject(client):
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "8000000")
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 1, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 6, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 11, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")
    body = _get(client)
    assert body["rebaseline"]["count"] == 1
    last = body["rebaseline"]["last"]
    assert last["reason"] == "decrease"
    assert last["delta_wh"] == 1000000 - 8000000
    assert last["from_wh"] == 8000000
    assert last["to_wh"] == 1000000


def test_rebaseline_jump_via_inject(client):
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "9000000")
    clock.add(60)
    mc.inject_live_for_tests("energy_wh", "9050000")  # +50 kWh jump
    clock.add(300)
    mc.inject_live_for_tests("energy_wh", "9050000")
    clock.add(300)
    mc.inject_live_for_tests("energy_wh", "9050000")  # confirm
    body = _get(client)
    assert body["rebaseline"]["count"] == 1
    last = body["rebaseline"]["last"]
    assert last["reason"] == "jump"
    assert last["delta_wh"] == 50000
    assert last["from_wh"] == 9000000
    assert last["to_wh"] == 9050000


def test_live_age_after_inject(client):
    mc.inject_live_for_tests("power_w", "100")
    mc.inject_live_for_tests("energy_wh", ONGRID)
    body = _get(client)
    assert body["live_age_s"]["power_w"] is not None
    assert body["live_age_s"]["energy_wh"] is not None
    assert body["live_age_s"]["power_w"] >= 0
    assert body["live_age_s"]["dht"] is None


def test_counters_reset_on_reset_for_tests_fine_seen_from_persist(client, tmp_path, monkeypatch):
    """Memory counters → 0 after reset; fine_seen restored from energy_day."""
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 30)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    mc.inject_live_for_tests("power_w", "nan")
    assert _get(client)["fine_seen"] is True
    assert _get(client)["last_absorb"] is not None
    # persist + reset process memory
    path = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    import asyncio

    asyncio.run(mc.save_state_now())
    raw = path.read_text()
    assert '"fine_seen": true' in raw or '"fine_seen":true' in raw
    mc.reset_for_tests()
    et.reset_for_tests()
    assert et.fine_seen() is False
    assert _get(client)["last_absorb"] is None
    assert _get(client)["nonfinite_rejects"]["power_w"] == 0
    # reload persist
    mc.load_state_at_boot()
    assert et.fine_seen() is True
    body = _get(client)
    assert body["fine_seen"] is True
    assert body["last_absorb"] is None  # memory-only, not persisted


# --- worker-path (fake MQTT through mqtt_worker) -----------------------------

def test_worker_nonfinite_power(monkeypatch, client):
    lags = _run_worker(
        monkeypatch,
        [_Msg(P + "power_w", "250"), _Msg(P + "power_w", "nan")],
        ticker=True,
    )
    body = _get(client)
    assert body["nonfinite_rejects"]["power_w"] >= 1
    assert lags and max(lags) < 0.15


def test_worker_nonfinite_dht(monkeypatch, client):
    _run_worker(
        monkeypatch,
        [
            _Msg(DHT_T, "22.5"),
            _Msg(DHT_H, "45.0"),
            _Msg(DHT_T, "nan"),
            _Msg(DHT_H, "inf"),
        ],
    )
    body = _get(client)
    assert body["nonfinite_rejects"]["dht_temperature_c"] >= 1
    assert body["nonfinite_rejects"]["dht_humidity_pct"] >= 1


def test_worker_absorb(monkeypatch, client):
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)

    # wall time advances between messages via side-effect in FakeClient — set before each yield
    times = [t0, t0 + 30]
    idx = {"i": 0}
    real_wall = et.wall_time

    def advancing():
        # after first energy, bump
        return times[min(idx["i"], len(times) - 1)]

    et.set_wall_time_for_tests(advancing)

    class AdvMsg(_Msg):
        pass

    stop = asyncio.Event()
    msgs = [_Msg(P + "energy_wh", ONGRID), _Msg(P + "energy_wh", OFFGRID)]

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
                for i, m in enumerate(msgs):
                    idx["i"] = i
                    yield m
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    monkeypatch.setattr(mc.aiomqtt, "Client", FakeClient)

    async def main():
        await asyncio.wait_for(mc.mqtt_worker(stop), 10)

    asyncio.run(main())
    body = _get(client)
    assert body["fine_seen"] is True
    assert body["last_absorb"] is not None
    assert body["last_absorb"]["step_wh"] == 231


def test_worker_coarse_hold(monkeypatch, client):
    clock = _Clock(1_700_000_000.0)
    et.set_wall_time_for_tests(clock)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    clock.add(30)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    clock.add(60)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 500))
    clock.add(10)
    # worker: 3 coarse holds → messages=3 episodes=1
    _run_worker(monkeypatch, [_Msg(P + "energy_wh", ONGRID)] * 3)
    body = _get(client)
    assert body["coarse_hold"]["messages"] == 3
    assert body["coarse_hold"]["episodes"] == 1
    # fine via inject, then worker hold → episodes=2
    clock.add(10)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 700))
    clock.add(10)
    _run_worker(monkeypatch, [_Msg(P + "energy_wh", ONGRID)])
    body = _get(client)
    assert body["coarse_hold"]["messages"] == 4
    assert body["coarse_hold"]["episodes"] == 2


def test_worker_rebaseline_decrease(monkeypatch, client):
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "8000000")
    times = [
        _lisbon_epoch(2026, 10, 8, 12, 1, 0),
        _lisbon_epoch(2026, 10, 8, 12, 6, 0),
        _lisbon_epoch(2026, 10, 8, 12, 11, 0),
    ]
    idx = {"i": 0}

    def advancing():
        return times[min(idx["i"], len(times) - 1)]

    et.set_wall_time_for_tests(advancing)
    msgs = [_Msg(P + "energy_wh", "1000000")] * 3
    stop = asyncio.Event()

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
                for i, m in enumerate(msgs):
                    idx["i"] = i
                    clock.set(times[i])
                    yield m
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    monkeypatch.setattr(mc.aiomqtt, "Client", FakeClient)
    asyncio.run(asyncio.wait_for(mc.mqtt_worker(stop), 10))
    body = _get(client)
    assert body["rebaseline"]["count"] == 1
    assert body["rebaseline"]["last"]["reason"] == "decrease"


def test_worker_rebaseline_jump(monkeypatch, client):
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "9000000")
    times = [
        _lisbon_epoch(2026, 10, 8, 12, 1, 0),
        _lisbon_epoch(2026, 10, 8, 12, 6, 0),
        _lisbon_epoch(2026, 10, 8, 12, 11, 0),
    ]
    idx = {"i": 0}
    et.set_wall_time_for_tests(lambda: times[min(idx["i"], 2)])
    msgs = [_Msg(P + "energy_wh", "9050000")] * 3
    stop = asyncio.Event()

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
                for i, m in enumerate(msgs):
                    idx["i"] = i
                    yield m
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    monkeypatch.setattr(mc.aiomqtt, "Client", FakeClient)
    asyncio.run(asyncio.wait_for(mc.mqtt_worker(stop), 10))
    body = _get(client)
    assert body["rebaseline"]["count"] == 1
    assert body["rebaseline"]["last"]["reason"] == "jump"


def test_worker_live_age(monkeypatch, client):
    _run_worker(monkeypatch, [_Msg(P + "power_w", "120"), _Msg(P + "voltage_v", "230")])
    body = _get(client)
    assert body["live_age_s"]["power_w"] is not None
    assert body["live_age_s"]["voltage_v"] is not None


def test_worker_ingest_get_does_not_stall_loop(monkeypatch, client, tmp_path):
    """GET snapshot must not block the event loop (lock held without await)."""
    # Behavioural fail-on-main: route must exist (404 at d11aa1d).
    assert client.get("/telemetry/mystique/ingest", headers=_AUTH).status_code == 200
    lags = _run_worker(
        monkeypatch,
        [_Msg(P + "power_w", "1")] * 5
        + [_Msg(P + "energy_wh", ONGRID)]
        + [_Msg(P + "power_w", "2")] * 20,
        ticker=True,
    )
    assert lags
    stall = max(lags)
    # Optional local artifact (tmp only — CI has no /workspace)
    (tmp_path / "loop-stall.txt").write_text(f"{stall:.6f}\n")
    assert stall < 0.15, f"loop stall {stall:.3f}s"
