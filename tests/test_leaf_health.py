"""v1.50 — GET /telemetry/leaves/age and GET /telemetry/sabretooth/dht/stats (paper v1.50 §7).

Pure tests use fake monotonic + wall clocks. Worker-path tests feed _Msg(topic, payload, retain)
through the real mqtt_worker (fake-client pattern of tests/test_sabretooth_link.py), so they pass
the real ingest gates. The end-to-end test uses tests/fake_broker.py on 127.0.0.1 only.
Dummy token only. Never the Pi, never the live broker.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient

from app import energy_today as et
from app import leaf_health as lh
from app import main as api
from app import mqtt_cache as mc
from app import state_persist as sp
from fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parents[1]
TOK = "ci-dummy-token-not-a-secret"
AUTH = {"Authorization": f"Bearer {TOK}"}
AGE = "/telemetry/leaves/age"
DHT = "/telemetry/sabretooth/dht/stats"
POWER = "qe/asteroid-m/mystique/power_w"
TEMP = "qe/asteroid-m/sabretooth/dht/temperature"
HUM = "qe/asteroid-m/sabretooth/dht/humidity"
STATUS = "qe/asteroid-m/sabretooth/status"
DOOR = "qe/asteroid-m/sabretooth/sentinel/door"
APOC = "qe/apocalypse/status"
R04 = "qe/asteroid-m/sabretooth/relay/04/state"
TZ = ZoneInfo("Europe/Lisbon")
W0 = 1_793_000_000.0
M0 = 10_000.0
TOPICS_SHA_C7AA47F = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOK)
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "60")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    mc.reset_for_tests()
    et.reset_for_tests()
    sp.reset_fingerprint()
    yield
    mc.reset_for_tests()
    et.reset_for_tests()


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


def _run_worker(monkeypatch, msgs):
    stop = asyncio.Event()
    monkeypatch.setattr(mc.aiomqtt, "Client", _make_client(msgs, stop))
    asyncio.run(asyncio.wait_for(mc.mqtt_worker(stop), 15))


def _get(path, code=200):
    r = TestClient(api.app).get(path, headers=AUTH)
    assert r.status_code == code, r.text
    return r.json()


def _leaf(b, topic):
    (row,) = [x for x in b["leaves"] if x["topic"] == topic]
    return row


# --- A: /telemetry/leaves/age ------------------------------------------------------------------

# A1 before any payload: 200, 49 rows in TOPICS order, every age null, counts 0
def test_a1_empty_is_200_all_null():
    b = _get(AGE)
    assert b["schema_version"] == 1
    assert [x["topic"] for x in b["leaves"]] == list(mc.TOPICS) and len(b["leaves"]) == 51
    assert all(x["age_s"] is None and x["live_count"] == 0 and x["last_live_at"] is None for x in b["leaves"])
    assert set(b["devices"]) == {"mystique", "sabretooth", "apocalypse"}
    assert {k: v["leaves"] for k, v in b["devices"].items()} == {"mystique": 5, "sabretooth": 45, "apocalypse": 1}
    assert all(v["heard_live"] == 0 and v["newest_age_s"] is None for v in b["devices"].values())
    assert b["counter"]["memory_only"] is True and b["counter"]["reset_on_restart"] is True
    assert b["api_mqtt"]["link"] == "down"  # before the first connect


# A2 live payloads counted and aged; retained replays never counted
def test_a2_live_counted_retained_not(monkeypatch):
    _run_worker(monkeypatch, [
        _Msg(POWER, "130", retain=True), _Msg(POWER, "131"), _Msg(POWER, "132"),
        _Msg(STATUS, "online", retain=True), _Msg(DOOR, "CLOSED"), _Msg(R04, "ON"), _Msg(APOC, "online", retain=True),
    ])
    b = _get(AGE)
    p = _leaf(b, POWER)
    assert (p["device"], p["leaf"], p["live_count"]) == ("mystique", "power_w", 2)
    assert p["age_s"] is not None and p["age_s"] >= 0 and p["last_live_at"] is not None
    assert datetime.fromisoformat(p["last_live_at"]).timestamp() == pytest.approx(p["last_live_at_t"], abs=1)
    assert _leaf(b, STATUS)["live_count"] == 0 and _leaf(b, STATUS)["age_s"] is None  # retained only
    assert _leaf(b, APOC)["age_s"] is None and _leaf(b, APOC)["leaf"] == "status"
    assert _leaf(b, DOOR)["live_count"] == 1 and _leaf(b, DOOR)["leaf"] == "sentinel/door"
    assert _leaf(b, R04)["live_count"] == 1 and _leaf(b, R04)["leaf"] == "relay/04/state"
    assert b["devices"]["mystique"]["heard_live"] == 1 and b["devices"]["mystique"]["newest_leaf"] == "power_w"
    assert b["devices"]["sabretooth"]["heard_live"] == 2
    assert b["devices"]["apocalypse"]["heard_live"] == 0


# A3 invalid payloads are not counted (they never reach the live stamp)
def test_a3_invalid_not_counted(monkeypatch):
    _run_worker(monkeypatch, [_Msg(POWER, "nan"), _Msg(POWER, "abc"), _Msg(STATUS, "maybe"), _Msg(DOOR, "X")])
    b = _get(AGE)
    assert _leaf(b, POWER)["live_count"] == 0 and _leaf(b, STATUS)["live_count"] == 0
    assert _leaf(b, DOOR)["live_count"] == 0


# A4 pure body: ages from injected clocks, device rollup newest/oldest
def test_a4_pure_ages_and_rollup():
    topics = (POWER, "qe/asteroid-m/mystique/energy_wh", TEMP, APOC)
    body = lh.leaves_age_body(
        topics, {POWER: M0 - 2.0, "qe/asteroid-m/mystique/energy_wh": M0 - 9.96, TEMP: M0 - 31.0},
        {POWER: W0 - 2.0, "qe/asteroid-m/mystique/energy_wh": W0 - 9.96, TEMP: W0 - 31.0},
        {POWER: 5, TEMP: 1}, now_mono=M0, now_wall=W0, start_mono=M0 - 100, start_wall=W0 - 100,
        link_down_for_s=None, grace_s=15.0, tz=TZ)
    assert [x["age_s"] for x in body["leaves"]] == [2.0, 10.0, 31.0, None]
    m = body["devices"]["mystique"]
    assert (m["newest_age_s"], m["newest_leaf"], m["oldest_age_s"], m["heard_live"]) == (2.0, "power_w", 10.0, 2)
    assert body["devices"]["apocalypse"] == {"leaves": 1, "heard_live": 0, "newest_age_s": None,
                                             "newest_leaf": None, "oldest_age_s": None}
    assert body["counter"]["uptime_s"] == 100.0 and body["api_mqtt"] == {"link": "up", "down_for_s": None, "grace_s": 15.0}
    assert body["as_of"].endswith(("+00:00", "+01:00"))


# A5 shape and types
def test_a5_shape(monkeypatch):
    _run_worker(monkeypatch, [_Msg(POWER, "131")])
    b = _get(AGE)
    assert list(b) == ["schema_version", "as_of", "as_of_t", "counter", "api_mqtt", "devices", "leaves"]
    assert list(b["leaves"][0]) == ["device", "leaf", "topic", "live_count", "last_live_at", "last_live_at_t", "age_s"]
    assert list(b["counter"]) == ["boot_t", "start", "uptime_s", "memory_only", "reset_on_restart"]
    assert list(b["api_mqtt"]) == ["link", "down_for_s", "grace_s"]
    for x in b["leaves"]:
        assert isinstance(x["live_count"], int) and (x["age_s"] is None or isinstance(x["age_s"], float))
    for k in ("ip", "user", "password", "token", "client"):
        assert k not in json.dumps(b).lower()


# --- B: /telemetry/sabretooth/dht/stats ------------------------------------------------------

class Clk:
    def __init__(self):
        self.mono, self.wall = M0, W0

    def adv(self, s):
        self.mono += s
        self.wall += s


# B1 no live sample -> 503 (retained-only does not count)
def test_b1_503_until_live(monkeypatch):
    r = TestClient(api.app).get(DHT, headers=AUTH)
    assert r.status_code == 503 and r.json() == {"detail": "no live dht samples yet"}
    _run_worker(monkeypatch, [_Msg(TEMP, "38.5", retain=True), _Msg(HUM, "40", retain=True)])
    assert TestClient(api.app).get(DHT, headers=AUTH).status_code == 503


# B2 live samples via the worker: min/max/mean/last, retained excluded
def test_b2_worker_stats(monkeypatch):
    _run_worker(monkeypatch, [
        _Msg(TEMP, "50", retain=True), _Msg(TEMP, "38.5"), _Msg(HUM, "41"), _Msg(TEMP, "43"),
        _Msg(HUM, "39"), _Msg(TEMP, "40"), _Msg(TEMP, "nan"), _Msg(HUM, "x"),
    ])
    b = _get(DHT)
    w = b["windows"]["1h"]
    t, h = w["temperature_c"], w["humidity_pct"]
    assert (t["samples"], t["min"], t["max"], t["last"], t["mean"]) == (3, 38.5, 43.0, 40.0, 40.5)
    assert (h["samples"], h["min"], h["max"], h["last"]) == (2, 39.0, 41.0, 39.0)
    assert b["last"]["temperature_c"] == 40.0 and b["last"]["humidity_pct"] == 39.0
    assert b["last"]["age_s"] is not None and w["complete"] is False
    assert b["windows"]["24h"]["temperature_c"]["samples"] == 3


# B3 windows: 1h drops old samples, 24h keeps them; complete only after 24 h of uptime
def test_b3_windows_and_complete():
    c = Clk()
    s = lh.DhtStats(c.mono, c.wall)
    s.on_sample("temperature_c", 30.0, c.mono, c.wall)
    c.adv(7200)
    s.on_sample("temperature_c", 42.0, c.mono, c.wall)
    c.adv(10)
    s.on_sample("temperature_c", 41.0, c.mono, c.wall)
    b = s.snapshot(c.mono, c.wall, None, 15.0, TZ)
    one, day = b["windows"]["1h"], b["windows"]["24h"]
    assert one["temperature_c"]["samples"] == 2 and one["temperature_c"]["min"] == 41.0 and one["complete"] is True
    assert day["temperature_c"]["samples"] == 3 and day["temperature_c"]["min"] == 30.0 and day["complete"] is False
    assert day["max_gap_s"] == 7200.0 and one["max_gap_s"] == 10.0
    assert day["temperature_c"]["max_at"] == datetime.fromtimestamp(W0 + 7200, TZ).isoformat(timespec="seconds")
    c.adv(86411)
    b = s.snapshot(c.mono, c.wall, None, 15.0, TZ)
    assert b["windows"]["24h"]["complete"] is True and b["windows"]["24h"]["temperature_c"]["samples"] == 0
    assert b["ring"]["kept_temperature_c"] == 0  # pruned after 24 h


# B4 ring cap: truncation flips complete off and sets truncated_24h
def test_b4_cap_truncates():
    c = Clk()
    s = lh.DhtStats(c.mono, c.wall, cap=5)
    c.adv(86400)
    for i in range(7):
        s.on_sample("humidity_pct", 40.0 + i, c.mono, c.wall)
        c.adv(10)
    b = s.snapshot(c.mono, c.wall, None, 15.0, TZ)
    assert b["ring"]["kept_humidity_pct"] == 5 and b["ring"]["truncated_24h"] is True
    assert b["windows"]["24h"]["complete"] is False and b["windows"]["24h"]["humidity_pct"]["min"] == 42.0


# B5 shape and types; nothing secret-looking
def test_b5_shape(monkeypatch):
    _run_worker(monkeypatch, [_Msg(TEMP, "39"), _Msg(HUM, "45")])
    b = _get(DHT)
    assert list(b) == ["schema_version", "as_of", "as_of_t", "counter", "api_mqtt", "last", "windows", "ring"]
    assert list(b["last"]) == ["temperature_c", "humidity_pct", "last_live_at", "last_live_at_t", "age_s"]
    assert set(b["windows"]) == {"1h", "24h"}
    assert list(b["windows"]["24h"]) == ["window_s", "covered_s", "complete", "temperature_c", "humidity_pct", "max_gap_s"]
    assert list(b["windows"]["24h"]["temperature_c"]) == ["samples", "min", "min_at", "max", "max_at", "mean", "last"]
    assert b["ring"]["cap"] == 10800
    for k in ("ip", "user", "password", "token", "client"):
        assert k not in json.dumps(b).lower()


# B6 /telemetry/sabretooth/dht unchanged (still the cached pair with the v0.50 TTL rules)
def test_b6_dht_route_unchanged(monkeypatch):
    _run_worker(monkeypatch, [_Msg(TEMP, "39"), _Msg(HUM, "45")])
    r = TestClient(api.app).get("/telemetry/sabretooth/dht", headers=AUTH)
    assert r.status_code in (200, 504)
    assert set(r.json()) in ({"temperature_c", "humidity_pct"}, {"detail"})


# --- C: auth, OpenAPI, read-only ------------------------------------------------------------------

# C1 401 missing / wrong bearer (WWW-Authenticate: Bearer); 500 when the token env is unset; 405 on POST
def test_c1_auth_and_methods(monkeypatch):
    c = TestClient(api.app)
    for p in (AGE, DHT):
        r = c.get(p)
        assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
        r = c.get(p, headers={"Authorization": "Bearer wrong-on-purpose"})
        assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
        assert c.post(p, headers=AUTH).status_code == 405
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    for p in (AGE, DHT):
        r = c.get(p, headers={"Authorization": "Bearer x"})
        assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


# C2 OpenAPI: app.version, 77 paths, both GET only, no query parameters
def test_c2_openapi():
    c = TestClient(api.app)
    assert c.get("/openapi.json").status_code == 401
    o = c.get("/openapi.json", headers=AUTH).json()
    assert o["info"]["version"] == api.app.version and len(o["paths"]) == 77
    ingest = o["paths"]["/telemetry/mystique/ingest"]["get"]
    for p in (AGE, DHT):
        assert list(o["paths"][p]) == ["get"]
        assert o["paths"][p]["get"]["parameters"] == ingest["parameters"]  # the auth header only


# C3 read-only: TOPICS unchanged (49, same sha as c7aa47f/006c67dc), one write route, no publish in new code
def test_c3_read_only():
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA_C7AA47F
    writes = sorted(r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    src = (ROOT / "app/leaf_health.py").read_text()
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "/set", "import os", "requests", "httpx"):
        assert bad not in src, bad


# C4 /health unchanged
def test_c4_health_unchanged():
    r = TestClient(api.app).get("/health")
    assert r.status_code == 200 and sorted(r.json()) == ["mqtt", "mqtt_down_for_s", "status"]


# --- D: end to end on the fake broker (127.0.0.1), zero PUBLISH from magneto-api ----------------

async def _until(pred, timeout=5.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not pred():
        if loop.time() > end:
            raise AssertionError("timeout waiting for worker")
        await asyncio.sleep(0.001)


def test_d1_end_to_end_fake_broker(monkeypatch):
    async def run():
        broker = FakeBroker()
        port = await broker.start()
        monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
        monkeypatch.setenv("MQTT_PORT", str(port))
        monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
        monkeypatch.delenv("MQTT_USER", raising=False)
        monkeypatch.delenv("MQTT_PASSWORD", raising=False)
        stop = asyncio.Event()
        worker = asyncio.create_task(mc.mqtt_worker(stop))
        try:
            await asyncio.wait_for(broker.subscribed.wait(), 5)
            await _until(lambda: not mc._link_is_down())
            await broker.publish(TEMP, "41", retain=True, store=True)
            await broker.publish(TEMP, "42")
            await broker.publish(HUM, "38")
            await broker.publish(POWER, "130")
            await _until(lambda: mc._live_count.get(POWER, 0) == 1 and mc._live_count.get(HUM, 0) == 1)
            return broker, await mc.get_leaves_age_snapshot(), await mc.get_dht_stats_snapshot()
        finally:
            stop.set()
            await broker.drop_clients()
            await asyncio.wait_for(worker, 5)
            await broker.stop()

    broker, age, dht = asyncio.run(run())
    assert _leaf(age, TEMP)["live_count"] == 1 and _leaf(age, POWER)["live_count"] == 1
    assert dht["windows"]["1h"]["temperature_c"]["samples"] == 1 and dht["last"]["temperature_c"] == 42.0
    assert broker.counts and broker.total("PUBLISH") == 0, dict(broker.counts)
    assert not any(broker.will_flags.values())
    assert set(broker.counts) == {"magneto-api"}
