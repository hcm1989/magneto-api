"""v1.27 R1 — GET /telemetry/sabretooth/relays: read-only relay state + name map.

16 exact subscriptions qe/asteroid-m/sabretooth/relay/NN/state (33 -> 49), ON|OFF only (rejects counted
in ingest health), stale on LWT / link-down / unverified-since-reconnect, echo_only flag always true,
from_retained from the MQTT retain flag (Benje). Real worker over tests.fake_broker on 127.0.0.1 only.
Tests use only the HTTP surface + broker + main-existing module names, so on main they fail by
assertion (404 / missing key / timeout), not by import error.
"""
from __future__ import annotations

import asyncio
import os
import time

import httpx
import pytest

import app.main as api
import app.mqtt_cache as mc
from tests.fake_broker import FakeBroker

TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/sabretooth/relays"
IDS = [f"{i:02d}" for i in range(16)]
NAMES = ["KB"] + [f"K{i}" for i in range(1, 10)] + [f"Reserva {i}" for i in range(1, 7)]
T = {rid: f"qe/asteroid-m/sabretooth/relay/{rid}/state" for rid in IDS}


@pytest.fixture(autouse=True)
def _iso(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    mc.reset_for_tests()
    yield
    mc.reset_for_tests()


async def _get(path=P, headers=H):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://t") as c:
        return await c.get(path, headers=headers)


async def _snap():
    r = await _get()
    assert r.status_code == 200, r.status_code
    return r.json()


async def _until(pred, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if await pred():
                return
        except AssertionError:
            pass
        await asyncio.sleep(0.02)
    assert await pred(), "condition not reached"


def _by_id(s):
    return {e["id"]: e for e in s["relays"]}


async def _rig(monkeypatch, body, *, status_retained=True):
    broker = FakeBroker()
    port = await broker.start()
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("MQTT_PORT", str(port))
    monkeypatch.delenv("MQTT_USER", raising=False)
    monkeypatch.delenv("MQTT_PASSWORD", raising=False)
    stop = asyncio.Event()
    worker = asyncio.create_task(mc.mqtt_worker(stop))
    try:
        await asyncio.wait_for(broker.subscribed.wait(), 5)
        end = time.monotonic() + 5
        while mc._link_is_down() and time.monotonic() < end:
            await asyncio.sleep(0.01)
        if status_retained:
            await broker.publish(mc.STATUS_TOPIC, "online", retain=True)
        await body(broker)
    finally:
        stop.set()
        await broker.drop_clients()
        await asyncio.wait_for(worker, 5)
        await broker.stop()
    return broker


async def _reconnect(broker):
    await broker.drop_clients()
    end = time.monotonic() + 5
    while not broker.subs and time.monotonic() < end:
        await asyncio.sleep(0.01)
    while mc._link_is_down() and time.monotonic() < end:
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.1)


def run(monkeypatch, body, **kw):
    return asyncio.run(_rig(monkeypatch, body, **kw))


# T1 route + 16 ids + names (+ auth)
def test_t1_route_ids_names_auth(monkeypatch):
    async def body(b):
        assert (await _get(headers={})).status_code == 401
        s = await _snap()
        assert [e["id"] for e in s["relays"]] == IDS
        assert [e["name"] for e in s["relays"]] == NAMES
        assert all(set(e) == {"id", "name", "state", "last_seen_t", "from_retained", "stale", "mode", "mode_source"} for e in s["relays"])  # v1.30: + mode, mode_source
    run(monkeypatch, body)


# T2 retained replay -> state, fresh once status online
def test_t2_retained_replay(monkeypatch):
    async def body(b):
        for i, rid in enumerate(IDS):
            b.retained[T[rid]] = b"ON" if i % 2 else b"OFF"
        await _reconnect(b)

        async def ok():
            s = _by_id(await _snap())
            return all(s[r]["state"] == ("ON" if i % 2 else "OFF") and not s[r]["stale"] for i, r in enumerate(IDS))
        await _until(ok)
        s = await _snap()
        assert s["status"] == "online" and s["status_link_down"] is False
        assert all(isinstance(e["last_seen_t"], float) for e in s["relays"])
    run(monkeypatch, body)


# T3 live ON then OFF, last_seen_t advances
def test_t3_live_updates(monkeypatch):
    async def body(b):
        await b.publish(T["03"], "ON")
        await _until(lambda: _st("03", "ON"))
        t1 = _by_id(await _snap())["03"]["last_seen_t"]
        await asyncio.sleep(0.05)
        await b.publish(T["03"], "OFF")
        await _until(lambda: _st("03", "OFF"))
        e = _by_id(await _snap())["03"]
        assert e["last_seen_t"] > t1 and e["stale"] is False
        assert abs(e["last_seen_t"] - time.time()) < 5
    run(monkeypatch, body)


async def _st(rid, v):
    return _by_id(await _snap())[rid]["state"] == v


# T4 strict ON|OFF, rejects counted, previous kept, " ON " accepted
def test_t4_rejects(monkeypatch):
    async def body(b):
        await b.publish(T["05"], "OFF")
        await _until(lambda: _st("05", "OFF"))
        for bad in ("on", "1", "", "ONN"):
            await b.publish(T["05"], bad)
        await b.publish(T["06"], " ON ")
        await _until(lambda: _st("06", "ON"))
        assert (await _snap())["relays"][5]["state"] == "OFF"
        r = await _get("/telemetry/mystique/ingest")
        rej = r.json()["relay_state_rejects"]
        assert rej["05"] == 4 and rej["06"] == 0 and set(rej) == set(IDS)
    run(monkeypatch, body)


# T5 LWT offline -> all stale, values kept
def test_t5_lwt_stale(monkeypatch):
    async def body(b):
        for rid in IDS:
            await b.publish(T[rid], "ON")
        await _until(lambda: _allf(lambda e: e["state"] == "ON" and not e["stale"]))
        await b.publish(mc.STATUS_TOPIC, "offline", retain=True)
        await _until(lambda: _allf(lambda e: e["state"] == "ON" and e["stale"]))
        assert (await _snap())["status"] == "offline"
    run(monkeypatch, body)


async def _allf(f):
    return all(f(e) for e in (await _snap())["relays"])


# T6 reconnect -> unverified (stale) until republished; partial republish
def test_t6_reconnect_unverified(monkeypatch):
    async def body(b):
        for rid in IDS:
            await b.publish(T[rid], "OFF")  # live, not stored -> no replay
        await _until(lambda: _allf(lambda e: e["state"] == "OFF" and not e["stale"]))
        await _reconnect(b)
        await _until(lambda: _allf(lambda e: e["state"] == "OFF" and e["stale"]))
        for rid in IDS[:8]:
            await b.publish(T[rid], "ON")

        async def part():
            s = (await _snap())["relays"]
            return all(e["state"] == "ON" and not e["stale"] for e in s[:8]) and \
                all(e["state"] == "OFF" and e["stale"] for e in s[8:])
        await _until(part)
    run(monkeypatch, body)


# T7 link down past grace -> status null, link_down true, all stale
def test_t7_link_down(monkeypatch):
    async def body(b):
        for rid in IDS:
            await b.publish(T[rid], "ON")
        await _until(lambda: _allf(lambda e: not e["stale"]))
        monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "1")
        mc._link_down_since = mc._clock() - 100
        s = await _snap()
        assert s["status"] is None and s["status_link_down"] is True
        assert all(e["stale"] and e["state"] == "ON" for e in s["relays"])
        mc._link_down_since = None
    run(monkeypatch, body)


# T8 echo-only flag always true
def test_t8_echo_only_flag(monkeypatch):
    async def body(b):
        assert (await _snap())["echo_only_arming_unconfirmed"] is True
        await b.publish(T["00"], "ON")
        await _until(lambda: _st("00", "ON"))
        assert (await _snap())["echo_only_arming_unconfirmed"] is True
    run(monkeypatch, body)


# T9 49 exact topics, read-only, zero PUBLISH from the API
def test_t9_topics_no_publish(monkeypatch):
    seen = {}

    async def body(b):
        seen["subs"] = set().union(*b.subs.values())
        await b.publish(T["01"], "ON")
        await _until(lambda: _st("01", "ON"))
        seen["pub"] = b.total("PUBLISH")
    b = run(monkeypatch, body)
    assert len(mc.TOPICS) == 49 and len(set(mc.TOPICS)) == 49
    assert set(T.values()) <= set(mc.TOPICS) and set(T.values()) <= seen["subs"]
    assert all("+" not in t and "#" not in t and not t.endswith("/set") for t in mc.TOPICS)
    assert all(t.endswith("/state") for t in mc.TOPICS if "/relay/" in t)
    assert seen["pub"] == 0 and b.total("PUBLISH") == 0
    assert not any(b.will_flags.values())


# T10 never seen -> unknown / null, stale
def test_t10_never_seen(monkeypatch):
    async def body(b):
        s = await _snap()
        assert all(e["state"] == "unknown" and e["last_seen_t"] is None and e["stale"] for e in s["relays"])
    run(monkeypatch, body)


# Benje tweak: from_retained follows the retain flag; live after retained flips to false
def test_from_retained(monkeypatch):
    async def body(b):
        await b.publish(T["02"], "ON", retain=True)
        await _until(lambda: _st("02", "ON"))
        assert _by_id(await _snap())["02"]["from_retained"] is True
        await b.publish(T["02"], "OFF")
        await _until(lambda: _st("02", "OFF"))
        assert _by_id(await _snap())["02"]["from_retained"] is False
        await b.publish(T["02"], "ON", retain=True)
        await _reconnect(b)  # replay of stored retained
        await _until(lambda: _st("02", "ON"))
        e = _by_id(await _snap())["02"]
        assert e["from_retained"] is True and e["stale"] is False
    run(monkeypatch, body)
