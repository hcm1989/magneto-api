"""v1.21 — GET /telemetry/mystique/power/recent?window_s=N: /telemetry/mystique/snapshot + the last N s of
/telemetry/mystique/power/history in ONE read-only, lock-consistent read. Same bearer token (401 without).

T1 shape · T2 snapshot part == GET /telemetry/mystique/snapshot over 12 frozen scenes · T3 history tail ==
/power/history trimmed to t >= last_t - window_s (min/max over the tail, now_w rule, empty -> null + exact 503
detail) · T4 auth / 422 / 405 · T5 one _lock acquire, no publish · T6 every existing GET (52) byte-identical
to main 276e859 + /openapi.json differs only by the new path and info.version · T7 pins.
All e2e via TestClient, so on main they fail with 404 (behaviour).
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
from tests import golden_v121 as g21

from fastapi.testclient import TestClient

import app.main as api
import app.mqtt_cache as mc
from app import energy_today as et

ROOT = Path(__file__).resolve().parents[1]
TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/mystique/power/recent"
WALL0 = 1792266000.0
MONO0 = 90000.0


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
def clk(monkeypatch, tmp_path):
    c = Clock()
    monkeypatch.setattr(time, "time", lambda: c.wall)
    monkeypatch.setattr(mc, "_clock", lambda: c.mono)
    for k, v in (("MAGNETO_LINK_GRACE_S", "15"), ("MAGNETO_STALE_TTL_S", "30"), ("MAGNETO_TZ", "Europe/Lisbon"),
                 ("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))):
        monkeypatch.setenv(k, v)
    mc.reset_for_tests()
    yield c
    mc.reset_for_tests()


def _live_series(c: Clock, n: int, step: float = 2.0, base: int = 2000) -> None:
    """n live power_w through the real ingest path, `step` s apart (last one at the current clock)."""
    mc.mark_link_up_for_tests()
    for i in range(n):
        if i:
            c.tick(step)
        mc.inject_live_for_tests("power_w", str(base + (i * 37) % 900))


def _get(client, q: str = ""):
    r = client.get(P + q, headers=H)
    assert r.status_code == 200, r.text
    return r.json()


def _tail(hist: dict, window_s: int) -> list:
    s = hist["samples"]
    last = s[-1][0]
    return [x for x in s if x[0] >= last - window_s]


# --- T1 shape ---------------------------------------------------------------------------------------------
def test_t1_shape(client, clk):
    _live_series(clk, 60)
    b = _get(client)
    assert list(b) == ["snapshot", "history", "unavailable", "window_s", "as_of_t"]
    assert list(b["snapshot"]) == ["leaves", "stale", "link_down", "mqtt_down_for_s", "as_of_t"]
    assert list(b["history"]) == ["window_s", "samples", "min_w", "max_w", "now_w"]
    assert b["window_s"] == 90 and b["history"]["window_s"] == 90 and b["unavailable"] == {}
    assert b["as_of_t"] == b["snapshot"]["as_of_t"] == WALL0 + 118


# --- T2 snapshot part == /telemetry/mystique/snapshot (frozen scenes from tests/golden_v110.py) ----------------
@pytest.mark.parametrize("scene,link,values,myst", g10.SCENES)
def test_t2_snapshot_part_equals_snapshot_route(client, monkeypatch, tmp_path, scene, link, values, myst):
    for k, v in (("MAGNETO_LINK_GRACE_S", "15"), ("MAGNETO_STALE_TTL_S", "30"), ("MAGNETO_TZ", "Europe/Lisbon"),
                 ("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))):
        monkeypatch.setenv(k, v)
    try:
        for ttl_tick in (0.0, 45.0):  # fresh, then past the TTL (stale details)
            with g10.frozen(mc, et, g10.WALL0, g10.MONO0):
                mc.reset_for_tests()
                if myst:
                    g10.populate_mystique(mc, et, g10.WALL0)
                g10.set_sentinel(mc, link=link, values=values, mono=g10.MONO0)
            with g10.frozen(mc, et, g10.WALL0 + ttl_tick, g10.MONO0 + ttl_tick):
                snap = client.get("/telemetry/mystique/snapshot", headers=H)
                rec = client.get(P, headers=H)
            assert snap.status_code == 200 and rec.status_code == 200, (snap.text, rec.text)
            assert rec.json()["snapshot"] == snap.json(), (scene, ttl_tick)
    finally:
        mc.reset_for_tests()


# --- T3 history tail ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("q,w", [("", 90), ("?window_s=90", 90), ("?window_s=600", 600), ("?window_s=10", 10), ("?window_s=3600", 3600)])
def test_t3_tail_equals_power_history_trimmed(client, clk, q, w):
    _live_series(clk, 400)  # 798 s of 2 s samples
    full = client.get("/telemetry/mystique/power/history", headers=H).json()
    b = _get(client, q)
    want = _tail(full, w)
    assert b["history"]["samples"] == want and b["window_s"] == w and b["history"]["window_s"] == w
    assert b["history"]["min_w"] == min(x[1] for x in want) and b["history"]["max_w"] == max(x[1] for x in want)
    assert b["history"]["now_w"] == full["now_w"] == want[-1][1]
    assert len(want) == min(400, w // 2 + 1)


def test_t3_tail_keyed_to_last_sample_not_wall_clock(client, clk):
    _live_series(clk, 100)
    clk.tick(60)  # no new sample for 60 s: the tail still holds the last 90 s of samples
    b = _get(client)
    assert len(b["history"]["samples"]) == 46 and b["history"]["samples"][-1][0] == WALL0 + 198


def test_t3_tail_boundary_inclusive(client, clk):
    _live_series(clk, 50, step=10.0)
    s = _get(client, "?window_s=30")["history"]["samples"]
    assert [x[0] - s[-1][0] for x in s] == [-30.0, -20.0, -10.0, 0.0]


def test_t3_min_max_over_tail_only(client, clk):
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("power_w", "9000")  # old extreme, outside the 90 s tail
    mc.inject_live_for_tests("power_w", "10")
    for _ in range(60):
        clk.tick(2)
        mc.inject_live_for_tests("power_w", "2400")
    h = _get(client)["history"]
    assert h["min_w"] == 2400 and h["max_w"] == 2400
    full = client.get("/telemetry/mystique/power/history", headers=H).json()
    assert full["min_w"] == 10 and full["max_w"] == 9000


def test_t3_now_w_null_until_live(client, clk):
    t = clk.wall
    mc._power_history.extend([(t - 4, 1000.0), (t - 2, 1100.0), (t, 1200.0)])  # restored-style, never live
    b = _get(client)
    full = client.get("/telemetry/mystique/power/history", headers=H).json()
    assert full["now_w"] is None and b["history"]["now_w"] is None
    assert b["history"]["samples"] == [[t - 4, 1000.0], [t - 2, 1100.0], [t, 1200.0]]


def test_t3_empty_history(client, clk):
    b = _get(client)
    r = client.get("/telemetry/mystique/power/history", headers=H)
    assert r.status_code == 503 and r.json()["detail"] == "no power_w history yet"
    assert b["history"] is None and b["unavailable"] == {"history": "no power_w history yet"}
    assert b["window_s"] == 90 and b["snapshot"]["leaves"]["power_w"] is None


def test_t3_prunes_like_power_history(client, clk):
    _live_series(clk, 5)
    clk.tick(mc.POWER_HISTORY_WINDOW_S + 10)  # all samples older than the 1 h window
    b = _get(client)
    assert b["history"] is None and b["unavailable"] == {"history": "no power_w history yet"}
    assert client.get("/telemetry/mystique/power/history", headers=H).status_code == 503


# --- T4 auth / 422 / 405 ---------------------------------------------------------------------------------
def test_t4_401(client, clk):
    _live_series(clk, 5)
    assert client.get(P).status_code == 401
    assert client.get(P, headers={"Authorization": "Bearer wrong"}).status_code == 401


@pytest.mark.parametrize("q", ["?window_s=9", "?window_s=3601", "?window_s=0", "?window_s=-5", "?window_s=abc", "?window_s=1.5"])
def test_t4_422(client, clk, q):
    assert client.get(P + q, headers=H).status_code == 422


def test_t4_405(client):
    for m in ("post", "put", "patch", "delete"):
        assert getattr(client, m)(P, headers=H).status_code == 405


def test_t4_route_uses_the_shared_dependency():
    from app.auth import require_bearer_token

    r = next(r for r in api.app.routes if getattr(r, "path", "") == P)
    assert r.methods == {"GET"}
    assert any(d.call is require_bearer_token for d in r.dependant.dependencies)


# --- T5 one lock acquire, read-only -----------------------------------------------------------------------
def test_t5_one_lock_acquire_and_no_publish(clk, monkeypatch):
    _live_series(clk, 10)
    n = {"enter": 0}
    real = mc._lock

    class Spy:
        async def __aenter__(self):
            n["enter"] += 1
            return await real.__aenter__()

        async def __aexit__(self, *a):
            return await real.__aexit__(*a)

    monkeypatch.setattr(mc, "_lock", Spy())
    b = asyncio.run(mc.get_mystique_power_recent(90))
    assert n["enter"] == 1 and len(b["history"]["samples"]) == 10
    src = (ROOT / "app/mqtt_cache.py").read_text()
    fn = src[src.index("async def get_mystique_power_recent"):src.index("\n\n\n", src.index("async def get_mystique_power_recent"))]
    assert not re.search(r"publish|open\(|write|_save|persist", fn)


# --- T6 every existing GET byte-identical to main 276e859 --------------------------------------------------
def test_t6_existing_responses_byte_identical():
    raw = (ROOT / "tests/fixtures/v121_existing_golden.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "54400a8252ffd0fe486acc7643353850494f600b59c2cb565dba63297bef2510"
    golden = json.loads(raw)
    assert golden["_source"] == "magneto-api 276e859" and golden["unfrozen"] == []
    assert g21.existing_gets(api.app) == golden["routes"] and len(golden["routes"]) == 52
    assert "/telemetry/mystique/power/history" in golden["routes"] and P not in golden["routes"]
    now = g21.dump(TestClient(api.app), TOKEN)
    for k in ("docs|/docs", "docs|/docs/oauth2-redirect", "docs|/redoc"):  # v1.43: docs off (fixture keeps 200)
        assert now[k] == [404, "application/json", None]
        now[k] = golden["bodies"][k]
    diff = [k for k in golden["bodies"] if golden["bodies"][k] != now.get(k)]
    assert diff == [] and set(now) == set(golden["bodies"]), diff[:5]


def test_t6_openapi_only_new_path_and_version_differ():
    raw = (ROOT / "tests/fixtures/v121_openapi_main.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "3677b8419dbd4e49a7f297f8d5d0df1e6b6f4da1948a30832a009b6acaf31c7f"
    main = json.loads(raw)
    now = TestClient(api.app).get("/openapi.json", headers=H).json()
    assert main["info"] == {"title": "magneto-api", "version": "0.105.0"}
    assert now["info"] == {"title": "magneto-api", "version": api.app.version}
    assert set(now["paths"]) - set(main["paths"]) == {P, "/telemetry/mystique/energy/midnights", "/state/persist", "/telemetry/sabretooth/relays", "/control/sabretooth/relays/{rid}", "/telemetry/sabretooth/link-health", "/telemetry/leaves/age", "/telemetry/sabretooth/dht/stats", "/telemetry/mystique/energy/cost", "/telemetry/mystique/power/continuity", "/telemetry/mystique/power/stats", "/telemetry/mystique/energy/months", "/telemetry/mystique/energy/months/cost", "/telemetry/mystique/energy/window", "/telemetry/mystique/energy/weeks", "/telemetry/mystique/energy/weeks/cost", "/telemetry/mystique/energy/window/cost", "/telemetry/mystique/energy/daily", "/telemetry/mystique/energy/daily/cost", "/telemetry/sabretooth/dht/history", "/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger"} and set(main["paths"]) <= set(now["paths"])
    for p in main["paths"]:
        assert now["paths"][p] == main["paths"][p], p
    q = now["paths"][P]["get"]["parameters"][0]
    assert q["name"] == "window_s" and q["schema"] == {"type": "integer", "maximum": 3600, "minimum": 10, "default": 90, "title": "Window S"}
    rest = lambda d: {k: v for k, v in d.items() if k not in ("info", "paths")}
    assert rest(now) == rest(main)


# --- T7 pins --------------------------------------------------------------------------------------------
def test_t7_pins():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    assert re.search(r'^app = FastAPI\(title="magneto-api", version="0\.138\.0", lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None\)$',
                     (ROOT / "app/main.py").read_text(), re.M)
    assert re.search(r'^version = "0\.11\.0"$', (ROOT / "pyproject.toml").read_text(), re.M)
    writes = sorted([r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}])
    assert writes == ["/control/sabretooth/relays/{rid}"]  # v1.36 R3
    sha = lambda p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
    assert sha("requirements.txt") == "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de"
    assert sha("requirements-dev.txt") == "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97"
    src = (ROOT / "app/mqtt_cache.py").read_text()
    topics = sorted(set(re.findall(r'"(qe/[^"]+)"', src)))
    assert len(topics) == 36  # v1.27: 33 literals + the relay/{rid}/state template (16 exact subs)
    assert all(t.startswith("qe/asteroid-m/") or t == "qe/apocalypse/status" for t in topics)  # = main
    # v1.36: /set command path is in relay_command.py; main may reference the route.
    blob = (ROOT / "app/main.py").read_text() + src
    assert not re.search(r"\.publish\(|relay/(\+|#)|will=", blob)
    assert "/set" not in (ROOT / "app/mqtt_cache.py").read_text()
