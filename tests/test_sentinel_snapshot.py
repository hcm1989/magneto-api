"""v1.10 — GET /telemetry/sabretooth/sentinel/snapshot: one read-only, lock-consistent snapshot of
Sabretooth status + all 24 Sentinel leaves (route-form names, e.g. "cmd-230v"). v1.06 envelope:
null + link_down; never-seen beats link-down. Same bearer token as every leaf (401 without / wrong).

T1 shape · T2 parity with the 25 single routes over 7 states · T3 never-seen → null · T4 link-down
mapping + grace boundary + grace disabled · T5 auth · T6 atomic · T7 every existing GET byte-identical
to main e2adf60 (+ /openapi.json: only the new path and info.version differ) · T8 pins.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
from pathlib import Path

import pytest

from tests import golden_v110 as g10  # sets the env defaults before app import

from fastapi.testclient import TestClient

import app.main as api
import app.mqtt_cache as mc

ROOT = Path(__file__).resolve().parents[1]
TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/sabretooth/sentinel/snapshot"
KEYS = list(g10.SENT)  # route order, route-form names
GLOBAL = {k: "_last_sentinel_" + k.replace("-", "_") for k in KEYS}
BODY_KEY = {k: k.replace("-", "_") for k in KEYS}  # single routes' body key (cmd-230v -> cmd_230v)


@pytest.fixture(scope="module")
def client():
    with TestClient(api.app) as c:
        yield c


@pytest.fixture(autouse=True)
def _restore(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    saved = {k: getattr(mc, g) for k, g in GLOBAL.items()}
    st, ap, link = mc._last_status, mc._last_apocalypse_status, mc._link_down_since
    yield
    for k, v in saved.items():
        setattr(mc, GLOBAL[k], v)
    mc._last_status, mc._last_apocalypse_status, mc._link_down_since = st, ap, link


def _state(link: str, values: bool) -> None:
    g10.set_sentinel(mc, link=link, values=values, mono=mc._clock())


def _get(client, headers=H):
    return client.get(P, headers=headers)


# --- T1 shape -------------------------------------------------------------------------------
def test_t1_shape(client):
    _state("up", True)
    r = _get(client)
    assert r.status_code == 200
    b = r.json()
    assert list(b) == ["status", "status_link_down", "leaves", "link_down", "mqtt_down_for_s", "as_of_t"]
    assert list(b["leaves"]) == KEYS and len(KEYS) == 24
    assert "cmd-230v" in b["leaves"] and "cmd_230v" not in b["leaves"]
    assert b["leaves"]["door"] == "CLOSED" and b["leaves"]["k1"] == "ON" and b["leaves"]["id1"] == "OFF"
    assert set(v for k, v in b["leaves"].items() if k != "door") <= {"ON", "OFF"}
    assert b["status"] == "online" and b["status_link_down"] is False
    assert b["link_down"] == [] and b["mqtt_down_for_s"] is None and isinstance(b["as_of_t"], float)
    assert not any(re.search(r"day|[+-]\d\d:\d\d", k) for k in json.dumps(b).split('"') if k)


def test_t1_keys_follow_the_route_table():
    paths = [r.path for r in api.app.routes if "GET" in getattr(r, "methods", set())]
    leaf_routes = [p.rsplit("/", 1)[1] for p in paths if p.startswith("/telemetry/sabretooth/sentinel/")
                   and p.rsplit("/", 1)[1] not in ("inputs", "snapshot")]
    assert leaf_routes == KEYS == list(mc.SENTINEL_SNAPSHOT_KEYS)


# --- T2 parity with the 25 single routes over 7 states -------------------------------------
STATES = ["up-vals", "up-empty", "grace-vals", "past-vals", "past-one-never-seen", "grace-disabled", "status-offline"]


def _setup(name, monkeypatch):
    link, _, rest = name.partition("-")
    if name == "grace-disabled":
        _state("past", True)
        monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    elif name == "status-offline":
        _state("up", True)
        mc._last_status = "offline"
    elif name == "past-one-never-seen":
        _state("past", True)
        mc._last_sentinel_kb = None
    else:
        _state(link, rest == "vals")


@pytest.mark.parametrize("name", STATES)
def test_t2_parity(client, monkeypatch, name):
    _setup(name, monkeypatch)
    b = _get(client).json()
    for k in KEYS:
        r = client.get(f"/telemetry/sabretooth/sentinel/{k}", headers=H)
        if r.status_code == 200:
            assert b["leaves"][k] == r.json()[BODY_KEY[k]] and k not in b["link_down"], (name, k)
        elif r.status_code == 503:
            assert b["leaves"][k] is None and k not in b["link_down"], (name, k)
        else:
            assert r.status_code == 504 and b["leaves"][k] is None and k in b["link_down"], (name, k)
    s = client.get("/telemetry/sabretooth/status", headers=H)
    assert (b["status"], b["status_link_down"]) == (
        (s.json()["status"], False) if s.status_code == 200 else (None, s.status_code == 504)
    ), name


def test_t2_never_seen_beats_link_down(client):
    _state("past", True)
    mc._last_sentinel_kb = None
    b = _get(client).json()
    assert "kb" not in b["link_down"] and b["leaves"]["kb"] is None
    assert b["link_down"] == [k for k in KEYS if k != "kb"]
    assert client.get("/telemetry/sabretooth/sentinel/kb", headers=H).status_code == 503


# --- T3 never seen (restart) --------------------------------------------------------------------
def test_t3_never_seen_all_null(client):
    _state("grace", False)
    b = _get(client).json()
    assert b["leaves"] == {k: None for k in KEYS}
    assert b["link_down"] == [] and b["status"] is None and b["status_link_down"] is False
    assert b["mqtt_down_for_s"] == 5


# --- T4 link-down mapping, grace boundary, grace disabled --------------------------------------
def test_t4_past_grace(client):
    _state("past", True)
    b = _get(client).json()
    assert b["link_down"] == KEYS and set(b["leaves"].values()) == {None}
    assert b["status"] is None and b["status_link_down"] is True and b["mqtt_down_for_s"] == 40


def test_t4_boundary_equal_grace_is_not_down(client, monkeypatch):
    _state("up", True)
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.0)
    b = _get(client).json()
    assert b["link_down"] == [] and b["leaves"]["door"] == "CLOSED"
    assert client.get("/telemetry/sabretooth/sentinel/door", headers=H).status_code == 200
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.5)
    assert _get(client).json()["link_down"] == KEYS


def test_t4_grace_disabled(client, monkeypatch):
    _state("past", True)
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    b = _get(client).json()
    assert b["link_down"] == [] and b["leaves"]["door"] == "CLOSED" and b["mqtt_down_for_s"] is None


# --- T5 auth ---------------------------------------------------------------------------------
def test_t5_401_without_token(client):
    _state("up", True)
    r = client.get(P)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert "leaves" not in r.text


def test_t5_401_wrong_token(client):
    _state("up", True)
    assert client.get(P, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get(P, headers={"Authorization": TOKEN}).status_code == 401  # no "Bearer " scheme
    assert _get(client).status_code == 200


def test_t5_route_uses_the_shared_dependency():
    from app.auth import require_bearer_token

    route = next(r for r in api.app.routes if getattr(r, "path", None) == P)
    assert require_bearer_token in [d.call for d in route.dependant.dependencies]
    assert route.methods == {"GET"}


# --- T6 atomic snapshot --------------------------------------------------------------------
def test_t6_snapshot_is_atomic(monkeypatch):
    # fresh module lock for this loop (an earlier asyncio.run may have bound the old one); the
    # snapshot and the writer both use mc._lock, so the test still proves one-lock atomicity
    monkeypatch.setattr(mc, "_lock", asyncio.Lock())

    async def run():
        _state("up", True)
        for k in KEYS:
            setattr(mc, GLOBAL[k], "OFF")
        stop = False
        seen = []

        async def writer():
            flip = "ON"
            while not stop:
                async with mc._lock:
                    for k in KEYS:
                        setattr(mc, GLOBAL[k], flip)
                        await asyncio.sleep(0)
                flip = "OFF" if flip == "ON" else "ON"
                await asyncio.sleep(0)

        t = asyncio.create_task(writer())
        for _ in range(200):
            seen.append(set((await mc.get_sentinel_snapshot())["leaves"].values()))
            await asyncio.sleep(0)
        stop = True
        await t
        return seen

    seen = asyncio.run(run())
    assert all(len(s) == 1 for s in seen), [s for s in seen if len(s) != 1][:3]
    assert {next(iter(s)) for s in seen} == {"ON", "OFF"}


# --- T7 every existing GET byte-identical to main e2adf60 --------------------------------------
def test_t7_existing_responses_byte_identical():
    golden = json.loads((ROOT / "tests/fixtures/v110_existing_golden.json").read_text())
    assert golden["_source"] == "magneto-api e2adf60"
    assert golden["unfrozen"] == []  # every existing route's body is pinned
    c = TestClient(api.app)  # no lifespan, as when recorded
    assert g10.existing_gets(api.app) == golden["routes"]  # same route list, /inputs included
    assert "/telemetry/sabretooth/sentinel/inputs" in golden["routes"] and len(golden["routes"]) == 47
    now = g10.dump(c, TOKEN)
    for k in ("docs|/docs", "docs|/docs/oauth2-redirect", "docs|/redoc"):  # v1.43: docs off (fixture keeps 200)
        assert now[k] == [404, "application/json", None]
        now[k] = golden["bodies"][k]
    diff = [k for k in golden["bodies"] if golden["bodies"][k] != now.get(k)]
    assert diff == [] and set(now) == set(golden["bodies"]), diff[:5]


def test_t7_openapi_only_new_path_and_version_differ():
    main = json.loads((ROOT / "tests/fixtures/v110_openapi_main.json").read_text())
    now = TestClient(api.app).get("/openapi.json", headers=H).json()
    assert main["info"] == {"title": "magneto-api", "version": "0.102.0"}
    assert now["info"] == {"title": "magneto-api", "version": api.app.version}  # v1.19, v1.21
    assert set(now["paths"]) - set(main["paths"]) == {P, "/telemetry/mystique/energy/midnights", "/state/persist", "/telemetry/mystique/snapshot", "/telemetry/mystique/energy/snapshot", "/telemetry/mystique/power/recent", "/telemetry/sabretooth/relays", "/control/sabretooth/relays/{rid}", "/telemetry/sabretooth/link-health", "/telemetry/leaves/age", "/telemetry/sabretooth/dht/stats", "/telemetry/mystique/energy/cost", "/telemetry/mystique/power/continuity", "/telemetry/mystique/power/stats", "/telemetry/mystique/energy/months", "/telemetry/mystique/energy/months/cost", "/telemetry/mystique/energy/window", "/telemetry/mystique/energy/weeks", "/telemetry/mystique/energy/weeks/cost", "/telemetry/mystique/energy/window/cost", "/telemetry/mystique/energy/daily", "/telemetry/mystique/energy/daily/cost", "/telemetry/sabretooth/dht/history", "/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger"} and set(main["paths"]) <= set(now["paths"])
    for p in main["paths"]:
        assert now["paths"][p] == main["paths"][p], p
    rest = lambda d: {k: v for k, v in d.items() if k not in ("info", "paths")}
    assert rest(now) == rest(main)


# --- T8 pins -------------------------------------------------------------------------------
def test_t8_pins():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")    # v1.21
    assert re.search(r'^version = "0\.11\.0"$', (ROOT / "pyproject.toml").read_text(), re.M)
    gets = sorted(r.path for r in api.app.routes if "GET" in getattr(r, "methods", set()) and r.path.startswith("/telemetry/sabretooth/sentinel/"))
    assert P in gets and len(gets) == 26  # 24 leaves + inputs + snapshot
    writes = sorted(r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]  # v1.36 R3
    import hashlib

    sha = lambda p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
    assert sha("requirements.txt") == "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de"  # == main
    assert sha("requirements-dev.txt") == "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97"  # == main
    assert not re.search(r"relay/|/set\b", P)
