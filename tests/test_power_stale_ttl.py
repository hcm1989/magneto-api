"""v0.90 — power_w own stale TTL (MAGNETO_POWER_STALE_TTL_S, default 12 s) for the ~2 s cadence.

Uses only surfaces that exist on main (routes, env, mc._clock, inject_live_for_tests, mqtt_worker),
so on main these import fine and fail on behaviour.
"""
from __future__ import annotations

import asyncio
import os

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi import HTTPException
from fastapi.testclient import TestClient

from app import main as api
from app import mqtt_cache as mc

_AUTH = {"Authorization": f"Bearer {os.environ['MAGNETO_API_TOKEN']}"}

ROUTES = {
    "power_w": "/telemetry/mystique/power",
    "voltage_v": "/telemetry/mystique/voltage",
    "current_a": "/telemetry/mystique/current",
    "frequency_hz": "/telemetry/mystique/frequency",
}
VALUES = {"power_w": "250", "voltage_v": "230.1", "current_a": "1.2", "frequency_hz": "50.0"}


class _Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def clock(monkeypatch):
    monkeypatch.delenv("MAGNETO_POWER_STALE_TTL_S", raising=False)
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "30")
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    c = _Clock()
    monkeypatch.setattr(mc, "_clock", c)
    mc.reset_for_tests()
    mc._link_down_since = None  # link up
    yield c
    mc.reset_for_tests()


def _get(leaf: str):
    return TestClient(api.app).get(ROUTES[leaf], headers=_AUTH)


def _inject_all():
    for leaf, v in VALUES.items():
        mc.inject_live_for_tests(leaf, v)


def _power_events():
    return [(e["key"], e["state"]) for e in mc._events if e["key"] in ("power_w", "voltage_v")]


# 1 + 2: route default 12 s, boundary 11.9 fresh / 12.1 stale
def test_power_route_fresh_at_11_9_s(clock):
    mc.inject_live_for_tests("power_w", "250")
    clock.t += 11.9
    assert _get("power_w").status_code == 200


def test_power_route_504_at_12_1_s_default_ttl_12(clock):
    mc.inject_live_for_tests("power_w", "250")
    clock.t += 12.1
    r = _get("power_w")
    assert r.status_code == 504, r.text
    assert r.json()["detail"] == "power_w stale: last update 12 s ago (ttl 12 s)"


# 3: other leaves keep the global 30 s
def test_other_leaves_keep_global_30_s(clock):
    _inject_all()
    clock.t += 12.1
    for leaf in ("voltage_v", "current_a", "frequency_hz"):
        assert _get(leaf).status_code == 200, leaf
    clock.t += 30.0 - 12.1 + 1.0  # 31 s
    for leaf in ("voltage_v", "current_a", "frequency_hz"):
        r = _get(leaf)
        assert r.status_code == 504, leaf
        assert r.json()["detail"].endswith("(ttl 30 s)"), r.json()


# 4: env override / invalid / disable
def test_power_env_override_20(clock, monkeypatch):
    monkeypatch.setenv("MAGNETO_POWER_STALE_TTL_S", "20")
    mc.inject_live_for_tests("power_w", "250")
    clock.t += 15
    assert _get("power_w").status_code == 200
    clock.t += 6  # 21 s
    r = _get("power_w")
    assert r.status_code == 504
    assert "(ttl 20 s)" in r.json()["detail"]


@pytest.mark.parametrize("bad", ["abc", "nan", "inf", ""])
def test_power_env_invalid_falls_back_to_12(clock, monkeypatch, bad):
    monkeypatch.setenv("MAGNETO_POWER_STALE_TTL_S", bad)
    mc.inject_live_for_tests("power_w", "250")
    clock.t += 11.9
    assert _get("power_w").status_code == 200
    clock.t += 0.2  # 12.1 s
    r = _get("power_w")
    assert r.status_code == 504, (bad, r.text)
    assert "(ttl 12 s)" in r.json()["detail"]


def test_power_env_zero_disables_power_only(clock, monkeypatch):
    monkeypatch.setenv("MAGNETO_POWER_STALE_TTL_S", "0")
    _inject_all()
    clock.t += 31
    assert _get("power_w").status_code == 200
    assert _get("voltage_v").status_code == 504
    mc._check_leaf_stale()
    assert ("power_w", "stale") not in _power_events()
    assert ("voltage_v", "stale") in _power_events()


# 5: global kill switch also disables power (Q3)
def test_global_zero_disables_power_too(clock, monkeypatch):
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "0")
    mc.inject_live_for_tests("power_w", "250")
    clock.t += 60
    assert _get("power_w").status_code == 200
    mc._check_leaf_stale()
    assert _power_events() == []


# 6: event log uses the power TTL (Q2)
def test_events_power_stale_at_12_1_then_fresh(clock):
    _inject_all()
    clock.t += 11.9
    mc._check_leaf_stale()
    assert _power_events() == []
    clock.t += 0.2  # 12.1 s
    mc._check_leaf_stale()
    assert _power_events() == [("power_w", "stale")]  # voltage still within 30 s
    clock.t += 3
    mc.inject_live_for_tests("power_w", "260")
    evs = [e for e in mc._events if e["key"] == "power_w"]
    assert [e["state"] for e in evs] == ["stale", "fresh"]
    assert isinstance(evs[-1].get("dur_s"), int)


# 7: worker path — real mqtt_worker over a fake aiomqtt client
class _Msg:
    def __init__(self, topic: str, payload: str, retain: bool = False):
        self.topic = topic
        self.payload = payload.encode()
        self.retain = retain


def _fresh_status() -> int:
    try:
        api._require_fresh("power_w", mc.POWER_TOPIC)
    except HTTPException as exc:
        return exc.status_code
    return 200


def test_worker_path_power_stale_and_recovery(clock, monkeypatch):
    stop = asyncio.Event()
    seen: dict[str, object] = {}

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
                yield _Msg(mc.POWER_TOPIC, "250")  # live
                await asyncio.sleep(0)
                clock.t += 11.9
                seen["at_11_9"] = _fresh_status()
                clock.t += 0.2  # 12.1 s
                seen["at_12_1"] = _fresh_status()
                mc._check_leaf_stale()
                seen["events_stale"] = [(e["key"], e["state"]) for e in mc._events]
                yield _Msg(mc.POWER_TOPIC, "255", retain=True)  # retained: must not refresh
                await asyncio.sleep(0)
                seen["after_retained"] = _fresh_status()
                yield _Msg(mc.POWER_TOPIC, "260")  # live again
                await asyncio.sleep(0)
                seen["after_live"] = _fresh_status()
                seen["events_final"] = [(e["key"], e["state"]) for e in mc._events]
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    monkeypatch.setattr(mc.aiomqtt, "Client", FakeClient)

    async def run():
        await asyncio.wait_for(mc.mqtt_worker(stop), 10)

    asyncio.run(run())
    assert seen["at_11_9"] == 200
    assert seen["at_12_1"] == 504
    assert ("power_w", "stale") in seen["events_stale"]
    assert seen["after_retained"] == 504
    assert seen["after_live"] == 200
    pw = [s for k, s in seen["events_final"] if k == "power_w"]
    assert pw == ["stale", "fresh"], seen["events_final"]
