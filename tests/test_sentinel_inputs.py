"""v1.06 — GET /telemetry/sabretooth/sentinel/inputs: one read-only, lock-consistent snapshot of
Sabretooth status + the 11 inputs (K1–K9, manual, auto). Same bearer token as every leaf (Benje).

T1 shape · T2 parity with the 12 single routes · T3 never-seen → null · T4 link-down mapping +
grace boundary + grace disabled · T5 auth (Benje: 401 without / wrong token, 200 with) ·
T6 atomic snapshot · T7 every existing response byte-identical to main 54d1f5c · T8 pins.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
from pathlib import Path

import pytest

from tests import golden_v106 as gv  # sets the env defaults before app import

from fastapi.testclient import TestClient

import app.main as api
import app.mqtt_cache as mc

ROOT = Path(__file__).resolve().parents[1]
TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/sabretooth/sentinel/inputs"
KEYS = ["k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "manual", "auto"]


@pytest.fixture(scope="module")
def client():
    with TestClient(api.app) as c:
        yield c


@pytest.fixture(autouse=True)
def _restore(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    saved = {k: getattr(mc, f"_last_sentinel_{k}") for k in KEYS}
    st, link = mc._last_status, mc._link_down_since
    yield
    for k, v in saved.items():
        setattr(mc, f"_last_sentinel_{k}", v)
    mc._last_status, mc._link_down_since = st, link


def _get(client, headers=H):
    return client.get(P, headers=headers)


# --- T1 shape -------------------------------------------------------------------------------
def test_t1_shape(client):
    gv.set_state(mc, link="up", values=True)
    r = _get(client)
    assert r.status_code == 200
    b = r.json()
    assert list(b) == ["status", "status_link_down", "leaves", "link_down", "mqtt_down_for_s", "as_of_t"]
    assert list(b["leaves"]) == KEYS
    assert b["status"] == "online" and b["status_link_down"] is False
    assert b["leaves"]["k1"] == "ON" and b["leaves"]["manual"] == "ON" and b["leaves"]["auto"] == "OFF"
    assert b["link_down"] == [] and b["mqtt_down_for_s"] is None
    assert isinstance(b["as_of_t"], float)
    assert not any(re.search(r"day|[+-]\d\d:\d\d", k) for k in json.dumps(b).split('"') if k)


# --- T2 parity with the single routes over 6 states ------------------------------------------
STATES = [("up", True), ("up", False), ("grace", True), ("grace", False), ("past", True), ("past", False)]


@pytest.mark.parametrize("link,values", STATES)
def test_t2_parity(client, link, values):
    gv.set_state(mc, link=link, values=values)
    mc._last_sentinel_k3 = "ON" if values else None
    b = _get(client).json()
    for k in KEYS:
        r = client.get(f"/telemetry/sabretooth/sentinel/{k}", headers=H)
        if r.status_code == 200:
            assert b["leaves"][k] == r.json()[k] and k not in b["link_down"], k
        elif r.status_code == 503:
            assert b["leaves"][k] is None and k not in b["link_down"], k
        else:
            assert r.status_code == 504 and b["leaves"][k] is None and k in b["link_down"], k
    s = client.get("/telemetry/sabretooth/status", headers=H)
    assert (b["status"], b["status_link_down"]) == (
        (s.json()["status"], False) if s.status_code == 200 else (None, s.status_code == 504)
    )


def test_t2_parity_status_offline(client):
    gv.set_state(mc, link="up", values=True)
    mc._last_status = "offline"
    assert _get(client).json()["status"] == "offline"


# --- T3 never seen (restart, before retained deliveries) --------------------------------------
def test_t3_never_seen_all_null(client):
    gv.set_state(mc, link="grace", values=False)
    b = _get(client).json()
    assert b["leaves"] == {k: None for k in KEYS}
    assert b["link_down"] == [] and b["status"] is None and b["status_link_down"] is False
    assert b["mqtt_down_for_s"] == 5


# --- T4 link-down mapping, grace boundary, grace disabled -------------------------------------
def test_t4_past_grace(client):
    gv.set_state(mc, link="past", values=True)
    b = _get(client).json()
    assert b["link_down"] == KEYS and set(b["leaves"].values()) == {None}
    assert b["status"] is None and b["status_link_down"] is True and b["mqtt_down_for_s"] == 40


def test_t4_boundary_equal_grace_is_not_down(client, monkeypatch):
    gv.set_state(mc, link="up", values=True)
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.0)
    b = _get(client).json()
    assert b["link_down"] == [] and b["leaves"]["k1"] == "ON"
    assert client.get("/telemetry/sabretooth/sentinel/k1", headers=H).status_code == 200  # route agrees
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.5)
    assert _get(client).json()["link_down"] == KEYS


def test_t4_grace_disabled(client, monkeypatch):
    gv.set_state(mc, link="past", values=True)
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    b = _get(client).json()
    assert b["link_down"] == [] and b["leaves"]["k1"] == "ON" and b["mqtt_down_for_s"] is None
    assert client.get("/health").json() == {"status": "ok"}  # mirrors /health


# --- T5 auth (Benje) --------------------------------------------------------------------------
def test_t5_auth(client):
    gv.set_state(mc, link="up", values=True)
    r = client.get(P)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert client.get(P, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get(P, headers={"Authorization": TOKEN}).status_code == 401
    assert "leaves" not in r.text
    assert _get(client).status_code == 200


def test_t5_route_uses_the_shared_dependency():
    from app.auth import require_bearer_token

    route = next(r for r in api.app.routes if getattr(r, "path", None) == P)
    assert require_bearer_token in [d.call for d in route.dependant.dependencies]


# --- T6 atomic snapshot -----------------------------------------------------------------------
def test_t6_snapshot_is_atomic():
    async def run():
        gv.set_state(mc, link="up", values=True)
        for k in KEYS:
            setattr(mc, f"_last_sentinel_{k}", "OFF")
        stop = False
        seen = []

        async def writer():
            flip = "ON"
            while not stop:
                async with mc._lock:
                    for k in KEYS:
                        setattr(mc, f"_last_sentinel_{k}", flip)
                        await asyncio.sleep(0)  # yield mid-update, still holding the lock
                flip = "OFF" if flip == "ON" else "ON"
                await asyncio.sleep(0)

        t = asyncio.create_task(writer())
        for _ in range(200):
            seen.append(set((await mc.get_sentinel_inputs_snapshot())["leaves"].values()))
            await asyncio.sleep(0)
        stop = True
        await t
        return seen

    seen = asyncio.run(run())
    assert all(len(s) == 1 for s in seen), [s for s in seen if len(s) != 1][:3]
    assert {next(iter(s)) for s in seen} == {"ON", "OFF"}


# --- T7 every existing response byte-identical to main --------------------------------------
def test_t7_existing_responses_byte_identical(client):
    golden = json.loads((ROOT / "tests/fixtures/v106_existing_golden.json").read_text())
    assert golden["_source"] == "magneto-api 54d1f5c"
    now = gv.dump(client, TOKEN)
    diff = [k for k in golden["bodies"] if golden["bodies"][k] != now.get(k)]
    assert diff == [] and set(now) == set(golden["bodies"])


# --- T8 pins ----------------------------------------------------------------------------------
def test_t8_pins():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    assert re.search(r'^version = "0\.11\.0"$', (ROOT / "pyproject.toml").read_text(), re.M)
    gets = sorted(r.path for r in api.app.routes if "GET" in getattr(r, "methods", set()) and r.path.startswith("/telemetry/sabretooth/sentinel/"))
    assert P in gets and len(gets) == 26  # 24 leaves + inputs + snapshot (v1.10)
    writes = sorted([r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}])
    assert writes == ["/control/sabretooth/relays/{rid}"]  # v1.36 R3
    import hashlib

    sha = lambda p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
    assert sha("requirements.txt") == "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de"  # == main
    assert sha("requirements-dev.txt") == "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97"  # == main
