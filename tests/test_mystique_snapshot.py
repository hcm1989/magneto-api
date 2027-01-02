"""v1.13 — GET /telemetry/mystique/snapshot: one read-only, lock-consistent snapshot of Mystique's five
leaves (power_w, voltage_v, current_a, frequency_hz, energy_wh) + energy_kwh. Per leaf the single
route's outcome at the same instant: 503 -> null; link 504 -> null + link_down; TTL / retained /
restored 504 -> null + stale[leaf] = the route's exact detail. Same bearer token (401 without / wrong).

T1 shape · T2 parity with the 5 single routes over 8 states · T3 absolute rules (power 12 s TTL,
grace boundary, never-seen beats link-down, energy_kwh) · T4 auth · T5 atomic · T6 every existing GET
(48) byte-identical to main 6138bbe + /openapi.json differs only by the new path and info.version ·
T7 pins.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from pathlib import Path

import pytest

from tests import golden_v110 as g10  # sets the env defaults before app import
from tests import golden_v113 as g13

from fastapi.testclient import TestClient

import app.main as api
import app.mqtt_cache as mc

ROOT = Path(__file__).resolve().parents[1]
TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/mystique/snapshot"
KEYS = ["power_w", "voltage_v", "current_a", "frequency_hz", "energy_wh"]
ROUTE = {"power_w": "power", "voltage_v": "voltage", "current_a": "current",
         "frequency_hz": "frequency", "energy_wh": "energy"}
RAW = {"power_w": "2410", "voltage_v": "231.4", "current_a": "10.1", "frequency_hz": "50.01",
       "energy_wh": "1234567"}
WALL0, MONO0 = 1792220000.0, 80000.0


@pytest.fixture(scope="module")
def client():
    with TestClient(api.app) as c:
        yield c


class Clock:
    def __init__(self):
        self.wall, self.mono = WALL0, MONO0

    def tick(self, s: float) -> None:
        self.wall += s
        self.mono += s


@pytest.fixture
def clk(monkeypatch):
    c = Clock()
    monkeypatch.setattr(time, "time", lambda: c.wall)
    monkeypatch.setattr(mc, "_clock", lambda: c.mono)
    for k, v in (("MAGNETO_LINK_GRACE_S", "15"), ("MAGNETO_STALE_TTL_S", "30")):
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("MAGNETO_POWER_STALE_TTL_S", raising=False)
    mc.reset_for_tests()
    yield c
    mc.reset_for_tests()


def _live(*leaves):
    mc.mark_link_up_for_tests()
    for k in leaves or KEYS:
        mc.inject_live_for_tests(k, RAW[k])


def _snap(client):
    r = client.get(P, headers=H)
    assert r.status_code == 200
    return r.json()


# --- T1 shape -----------------------------------------------------------------------------------
def test_t1_shape(client, clk):
    _live()
    b = _snap(client)
    assert list(b) == ["leaves", "stale", "link_down", "mqtt_down_for_s", "as_of_t"]
    assert list(b["leaves"]) == KEYS + ["energy_kwh"]
    assert b["leaves"] == {"power_w": 2410.0, "voltage_v": 231.4, "current_a": 10.1, "frequency_hz": 50.01,
                           "energy_wh": 1234567.0, "energy_kwh": 1234.567}
    assert b["stale"] == {} and b["link_down"] == [] and b["mqtt_down_for_s"] is None
    assert b["as_of_t"] == WALL0
    assert "temperature_c" not in json.dumps(b) and "dht" not in b["leaves"]  # Q2: Mystique only
    assert tuple(KEYS) == mc.MYSTIQUE_SNAPSHOT_KEYS


# --- T2 parity with the 5 single routes over 8 states ------------------------------------------
def _st_fresh(c, mp):
    _live()


def _st_never_seen(c, mp):
    mc.mark_link_up_for_tests()


def _st_ttl_stale(c, mp):
    _live()
    c.tick(20)  # power (12 s) stale, the rest (30 s) fresh
    mc.inject_live_for_tests("voltage_v", RAW["voltage_v"])


def _st_retained_only(c, mp):
    mc.mark_link_up_for_tests()
    for k in KEYS:
        mc.inject_retain_for_tests(k, RAW[k])
    mc.inject_live_for_tests("current_a", RAW["current_a"])


def _st_restored(c, mp):
    mc.mark_link_up_for_tests()
    for k in KEYS:
        setattr(mc, "_last_" + k, float(RAW[k]))
        mc._restored_wall[k] = c.wall - 90.0


def _st_link_past(c, mp):
    _live("power_w", "voltage_v", "current_a", "energy_wh")  # frequency never seen
    mc._link_down_since = c.mono - 40.0


def _st_grace_boundary(c, mp):
    _live()
    mp.setattr(mc, "link_down_for_s", lambda: 15.0)


def _st_ttl_disabled(c, mp):
    _live()
    c.tick(500)
    mp.setenv("MAGNETO_STALE_TTL_S", "0")


STATES = {"fresh": _st_fresh, "never-seen": _st_never_seen, "ttl-stale": _st_ttl_stale,
          "retained-only": _st_retained_only, "restored": _st_restored, "link-past-grace": _st_link_past,
          "grace-boundary": _st_grace_boundary, "ttl-disabled": _st_ttl_disabled}


@pytest.mark.parametrize("name", list(STATES))
def test_t2_parity(client, clk, monkeypatch, name):
    STATES[name](clk, monkeypatch)
    b = _snap(client)
    outcomes = set()
    for k in KEYS:
        r = client.get(f"/telemetry/mystique/{ROUTE[k]}", headers=H)
        if r.status_code == 200:
            outcomes.add(200)
            assert b["leaves"][k] == r.json()[k] and k not in b["stale"] and k not in b["link_down"], (name, k)
            if k == "energy_wh":
                assert b["leaves"]["energy_kwh"] == r.json()["energy_kwh"]
        elif r.status_code == 503:
            outcomes.add(503)
            assert r.json()["detail"] == f"no {k} yet"
            assert b["leaves"][k] is None and k not in b["stale"] and k not in b["link_down"], (name, k)
        else:
            assert r.status_code == 504, (name, k, r.status_code)
            d = r.json()["detail"]
            assert b["leaves"][k] is None, (name, k)
            if "mqtt link down" in d:
                outcomes.add("link")
                assert k in b["link_down"] and k not in b["stale"], (name, k)
            else:
                outcomes.add("stale")
                assert b["stale"].get(k) == d and k not in b["link_down"], (name, k)
    assert set(b["stale"]) | set(b["link_down"]) <= set(KEYS)
    if b["leaves"]["energy_wh"] is None:
        assert b["leaves"]["energy_kwh"] is None
    # each state really exercises what its name says
    want = {"fresh": {200}, "never-seen": {503}, "ttl-stale": {"stale", 200}, "retained-only": {"stale", 200},
            "restored": {"stale"}, "link-past-grace": {"link", 503}, "grace-boundary": {200},
            "ttl-disabled": {200}}[name]
    assert outcomes == want, (name, outcomes)


# --- T3 absolute rules (independent of the single routes) -----------------------------------------
def test_t3_power_uses_its_own_12s_ttl(client, clk):
    _live()
    clk.tick(20)
    b = _snap(client)
    assert b["stale"] == {"power_w": "power_w stale: last update 20 s ago (ttl 12 s)"}
    assert b["leaves"]["power_w"] is None and b["leaves"]["voltage_v"] == 231.4


def test_t3_restored_never_fresh(client, clk):
    _st_restored(clk, None)
    b = _snap(client)
    assert b["stale"] == {k: f"{k} stale: restored, last update 90 s ago" for k in KEYS}
    assert set(b["leaves"].values()) == {None}


def test_t3_retained_only_is_stale(client, clk):
    _st_retained_only(clk, None)
    b = _snap(client)
    assert b["stale"]["voltage_v"] == "voltage_v stale: retained value, age unknown (ttl 30 s)"
    assert b["leaves"]["current_a"] == 10.1


def test_t3_grace_boundary(client, clk, monkeypatch):
    _live()
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.0)
    b = _snap(client)
    assert b["link_down"] == [] and b["leaves"]["power_w"] == 2410.0 and b["mqtt_down_for_s"] == 15
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.5)
    b = _snap(client)
    assert b["link_down"] == KEYS and b["stale"] == {} and b["mqtt_down_for_s"] == 16


def test_t3_never_seen_beats_link_down(client, clk):
    _st_link_past(clk, None)
    b = _snap(client)
    assert b["link_down"] == ["power_w", "voltage_v", "current_a", "energy_wh"]
    assert b["leaves"]["frequency_hz"] is None and "frequency_hz" not in b["stale"]
    assert b["mqtt_down_for_s"] == 40 and b["leaves"]["energy_kwh"] is None


def test_t3_link_beats_ttl(client, clk):
    _live()
    clk.tick(100)
    mc._link_down_since = clk.mono - 40.0
    b = _snap(client)
    assert b["link_down"] == KEYS and b["stale"] == {}


def test_t3_energy_kwh(client, clk):
    _live()
    clk.tick(20)
    mc.inject_live_for_tests("energy_wh", "1234999")
    assert _snap(client)["leaves"]["energy_kwh"] == round(1234999 / 1000, 3)
    clk.tick(40)
    b = _snap(client)
    assert b["leaves"]["energy_wh"] is None and b["leaves"]["energy_kwh"] is None


def test_t3_grace_disabled(client, clk, monkeypatch):
    _live()
    mc._link_down_since = clk.mono - 40.0
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    b = _snap(client)
    assert b["link_down"] == [] and b["mqtt_down_for_s"] is None and b["leaves"]["power_w"] == 2410.0


# --- T4 auth -----------------------------------------------------------------------------------------
def test_t4_401(client, clk):
    _live()
    r = client.get(P)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer" and "leaves" not in r.text
    assert client.get(P, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get(P, headers={"Authorization": TOKEN}).status_code == 401
    assert client.get(P, headers=H).status_code == 200


def test_t4_route_uses_the_shared_dependency():
    from app.auth import require_bearer_token

    route = next(r for r in api.app.routes if getattr(r, "path", None) == P)
    assert require_bearer_token in [d.call for d in route.dependant.dependencies]
    assert route.methods == {"GET"}


# --- T5 atomic ---------------------------------------------------------------------------------------
def test_t5_snapshot_is_atomic(clk, monkeypatch):
    monkeypatch.setattr(mc, "_lock", asyncio.Lock())

    async def run():
        _live()
        for k in KEYS:
            setattr(mc, "_last_" + k, 1.0)
        stop = False
        seen = []

        async def writer():
            v = 1.0
            while not stop:
                async with mc._lock:
                    for k in KEYS:
                        setattr(mc, "_last_" + k, v)
                        await asyncio.sleep(0)
                v = 2.0 if v == 1.0 else 1.0
                await asyncio.sleep(0)

        t = asyncio.create_task(writer())
        for _ in range(200):
            b = await mc.get_mystique_snapshot()
            seen.append({b["leaves"][k] for k in KEYS})
            await asyncio.sleep(0)
        stop = True
        await t
        return seen

    seen = asyncio.run(run())
    assert all(len(s) == 1 for s in seen), [s for s in seen if len(s) != 1][:3]
    assert {next(iter(s)) for s in seen} == {1.0, 2.0}


# --- T6 every existing GET byte-identical to main 6138bbe ----------------------------------------
def test_t6_existing_responses_byte_identical():
    golden = json.loads((ROOT / "tests/fixtures/v113_existing_golden.json").read_text())
    assert golden["_source"] == "magneto-api 6138bbe" and golden["unfrozen"] == []
    c = TestClient(api.app)
    assert g13.existing_gets(api.app) == golden["routes"] and len(golden["routes"]) == 48
    assert "/telemetry/sabretooth/sentinel/snapshot" in golden["routes"] and P not in golden["routes"]
    now = g13.dump(c, TOKEN)
    for k in ("docs|/docs", "docs|/docs/oauth2-redirect", "docs|/redoc"):  # v1.43: docs off (fixture keeps 200)
        assert now[k] == [404, "application/json", None]
        now[k] = golden["bodies"][k]
    diff = [k for k in golden["bodies"] if golden["bodies"][k] != now.get(k)]
    assert diff == [] and set(now) == set(golden["bodies"]), diff[:5]


def test_t6_openapi_only_new_path_and_version_differ():
    main = json.loads((ROOT / "tests/fixtures/v113_openapi_main.json").read_text())
    now = TestClient(api.app).get("/openapi.json", headers=H).json()
    assert main["info"] == {"title": "magneto-api", "version": "0.103.0"}
    assert now["info"] == {"title": "magneto-api", "version": api.app.version}  # v1.19, v1.21
    assert set(now["paths"]) - set(main["paths"]) == {P, "/telemetry/mystique/energy/midnights", "/state/persist", "/telemetry/mystique/energy/snapshot", "/telemetry/mystique/power/recent", "/telemetry/sabretooth/relays", "/control/sabretooth/relays/{rid}", "/telemetry/sabretooth/link-health", "/telemetry/leaves/age", "/telemetry/sabretooth/dht/stats", "/telemetry/mystique/energy/cost", "/telemetry/mystique/power/continuity", "/telemetry/mystique/power/stats", "/telemetry/mystique/energy/months", "/telemetry/mystique/energy/months/cost", "/telemetry/mystique/energy/window", "/telemetry/mystique/energy/weeks", "/telemetry/mystique/energy/weeks/cost", "/telemetry/mystique/energy/window/cost", "/telemetry/mystique/energy/daily", "/telemetry/mystique/energy/daily/cost", "/telemetry/sabretooth/dht/history", "/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger"} and set(main["paths"]) <= set(now["paths"])
    for p in main["paths"]:
        assert now["paths"][p] == main["paths"][p], p
    rest = lambda d: {k: v for k, v in d.items() if k not in ("info", "paths")}
    assert rest(now) == rest(main)


# --- T7 pins -----------------------------------------------------------------------------------------
def test_t7_pins():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")    # v1.21
    assert re.search(r'^version = "0\.11\.0"$', (ROOT / "pyproject.toml").read_text(), re.M)
    writes = sorted([r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}])
    assert writes == ["/control/sabretooth/relays/{rid}"]  # v1.36 R3
    sha = lambda p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
    assert sha("requirements.txt") == "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de"
    assert sha("requirements-dev.txt") == "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97"
    src = (ROOT / "app/mqtt_cache.py").read_text()
    topics = sorted(set(re.findall(r'"(qe/[^"]+)"', src)))
    assert len(topics) == 36  # v1.27: 33 literals + the relay/{rid}/state template (16 exact subs)
    assert all(t.startswith("qe/asteroid-m/") or t == "qe/apocalypse/status" for t in topics)
    assert not re.search(r"\.publish\(", (ROOT / "app/main.py").read_text() + src)
