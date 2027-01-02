"""v1.19 — GET /telemetry/mystique/energy/snapshot: /energy/today + /energy/hours + /energy/days?days=N in
one read-only, lock-consistent read. Per part the single route's outcome at the same instant: 200 body ->
parts[part]; 503 -> null + unavailable[part] = exact detail; link 504 -> null + link_down; TTL /
retained / restored 504 -> null + stale[part] = exact detail. Same bearer token (401 without / wrong).

T1 shape · T2 parity with the 3 single routes over 12 scenes · T3 absolute rules · T4 auth / 422 / 405 ·
T5 atomic · T6 every existing GET (49) byte-identical to main 6737dbf + /openapi.json differs only by the
new path and info.version · T7 pins. All e2e via TestClient, so on main they fail with 404 (behaviour).
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from tests import golden_v110 as g10  # sets the env defaults before app import
from tests import golden_v119 as g19

from fastapi.testclient import TestClient

import app.main as api
import app.mqtt_cache as mc
from app import energy_today as et
from app import state_persist as sp

ROOT = Path(__file__).resolve().parents[1]
TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/mystique/energy/snapshot"
PARTS = ["today", "hours", "days"]
LX = ZoneInfo("Europe/Lisbon")
WALL0 = datetime(2026, 10, 14, 12, 0, 0, tzinfo=LX).timestamp()
MONO0 = 80000.0
WAIT = {"today": "no energy today yet", "hours": "no energy hours yet", "days": "no energy days yet"}


def _resets():
    mc.reset_for_tests()
    et.reset_for_tests()
    for m in ("energy_days", "energy_hours", "energy_snapshots"):
        __import__(f"app.{m}", fromlist=["x"]).reset_for_tests()
    sp.reset_fingerprint()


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
    et.set_wall_time_for_tests(lambda: c.wall)
    for k, v in (("MAGNETO_LINK_GRACE_S", "15"), ("MAGNETO_STALE_TTL_S", "30"), ("MAGNETO_TZ", "Europe/Lisbon"),
                 ("MAGNETO_ENERGY_MAX_KW", "5"), ("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))):
        monkeypatch.setenv(k, v)
    _resets()
    yield c
    _resets()
    et.set_wall_time_for_tests(None)


def _prime(c: Clock, base: int = 6_288_000) -> int:
    """Two live energy_wh 10 s apart (fine baseline), like tests/test_energy_days.py::_inject_prime."""
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", str(base))
    c.tick(10)
    mc.inject_live_for_tests("energy_wh", str(base + 231))
    return base + 231


def _snap(client, q: str = ""):
    r = client.get(P + q, headers=H)
    assert r.status_code == 200, r.text
    return r.json()


def _single(client, part: str, days: int):
    q = {"today": "/telemetry/mystique/energy/today", "hours": "/telemetry/mystique/energy/hours",
         "days": f"/telemetry/mystique/energy/days?days={days}"}[part]
    return client.get(q, headers=H)


# --- T1 shape ---------------------------------------------------------------------------------------
def test_t1_shape(client, clk):
    _prime(clk)
    b = _snap(client)
    assert list(b) == ["parts", "unavailable", "stale", "link_down", "mqtt_down_for_s", "days", "as_of_t"]
    assert list(b["parts"]) == PARTS and all(isinstance(b["parts"][p], dict) for p in PARTS)
    assert b["unavailable"] == {} and b["stale"] == {} and b["link_down"] == [] and b["mqtt_down_for_s"] is None
    assert b["days"] == 7 and b["as_of_t"] == clk.wall and isinstance(b["as_of_t"], float)
    assert b["parts"]["days"]["days_requested"] == 7 and len(b["parts"]["days"]["days"]) == 7
    assert "energy_kwh" not in b["parts"] and "leaves" not in b  # not the v1.13 envelope


# --- T2 parity with the 3 single routes over 12 scenes ----------------------------------------------
def _sc_fresh(c, mp):
    _prime(c)


def _sc_never_seen(c, mp):
    mc.mark_link_up_for_tests()


def _sc_ttl_stale(c, mp):
    _prime(c)
    c.tick(40)


def _sc_retained_only(c, mp):
    mc.mark_link_up_for_tests()
    mc.inject_retain_for_tests("energy_wh", "6288000")


def _sc_restored(c, mp):
    mc.mark_link_up_for_tests()
    mc._last_energy_wh = 6288231.0
    mc._restored_wall["energy_wh"] = c.wall - 90.0


def _sc_link_past(c, mp):
    _prime(c)
    mc._link_down_since = c.mono - 40.0


def _sc_grace_boundary(c, mp):
    _prime(c)
    mp.setattr(mc, "link_down_for_s", lambda: 15.0)


def _sc_ttl_disabled(c, mp):
    _prime(c)
    c.tick(500)
    mp.setenv("MAGNETO_STALE_TTL_S", "0")


def _sc_builders_none(c, mp):
    _prime(c)
    mp.setenv("MAGNETO_TZ", "Nowhere/Invalid")  # live + fresh, but every builder returns None (bad tz)


def _sc_after_midnight(c, mp):
    c.wall = datetime(2026, 10, 13, 23, 55, 0, tzinfo=LX).timestamp()
    off = _prime(c, 5_000_000)
    c.tick(20)
    mc.inject_live_for_tests("energy_wh", str(off + 500))
    c.wall = datetime(2026, 10, 14, 0, 5, 0, tzinfo=LX).timestamp()
    c.mono += 60
    mc.inject_live_for_tests("energy_wh", str(off + 520))


SCENES = {"fresh": (_sc_fresh, 7), "never-seen": (_sc_never_seen, 7), "ttl-stale": (_sc_ttl_stale, 7),
          "retained-only": (_sc_retained_only, 7), "restored": (_sc_restored, 7),
          "link-past-grace": (_sc_link_past, 7), "grace-boundary": (_sc_grace_boundary, 7),
          "ttl-disabled": (_sc_ttl_disabled, 7), "builders-none": (_sc_builders_none, 7),
          "after-midnight": (_sc_after_midnight, 7), "fresh-days-1": (_sc_fresh, 1), "fresh-days-31": (_sc_fresh, 31)}
WANT = {"fresh": {200}, "never-seen": {503}, "ttl-stale": {"stale"}, "retained-only": {"stale"},
        "restored": {"stale"}, "link-past-grace": {"link"}, "grace-boundary": {200}, "ttl-disabled": {200},
        "builders-none": {503}, "after-midnight": {200}, "fresh-days-1": {200}, "fresh-days-31": {200}}


@pytest.mark.parametrize("name", list(SCENES))
def test_t2_parity(client, clk, monkeypatch, name):
    fn, days = SCENES[name]
    fn(clk, monkeypatch)
    b = _snap(client, "" if days == 7 else f"?days={days}")
    assert b["days"] == days
    outcomes = set()
    for p in PARTS:
        r = _single(client, p, days)
        if r.status_code == 200:
            outcomes.add(200)
            assert b["parts"][p] == r.json(), (name, p)
            assert p not in b["unavailable"] and p not in b["stale"] and p not in b["link_down"], (name, p)
        elif r.status_code == 503:
            outcomes.add(503)
            assert b["parts"][p] is None and b["unavailable"].get(p) == r.json()["detail"], (name, p)
            assert p not in b["stale"] and p not in b["link_down"], (name, p)
        else:
            assert r.status_code == 504, (name, p, r.status_code)
            d = r.json()["detail"]
            assert b["parts"][p] is None and p not in b["unavailable"], (name, p)
            if "mqtt link down" in d:
                outcomes.add("link")
                assert p in b["link_down"] and p not in b["stale"], (name, p)
            else:
                outcomes.add("stale")
                assert b["stale"].get(p) == d and p not in b["link_down"], (name, p)
    assert outcomes == WANT[name], (name, outcomes)
    if name == "after-midnight":
        assert b["parts"]["today"]["yesterday_kwh"] is not None


# --- T3 absolute rules ---------------------------------------------------------------------------------
def test_t3_never_seen_texts(client, clk):
    mc.mark_link_up_for_tests()
    b = _snap(client)
    assert b["parts"] == {p: None for p in PARTS} and b["unavailable"] == {p: "no energy_wh yet" for p in PARTS}


def test_t3_builder_none_texts(client, clk, monkeypatch):
    _sc_builders_none(clk, monkeypatch)
    b = _snap(client)
    assert b["unavailable"] == WAIT and b["stale"] == {} and b["link_down"] == []


def test_t3_ttl_text_and_link_beats_ttl(client, clk):
    _prime(clk)
    clk.tick(40)
    b = _snap(client)
    assert b["stale"] == {p: "energy_wh stale: last update 40 s ago (ttl 30 s)" for p in PARTS}
    mc._link_down_since = clk.mono - 40.0
    b = _snap(client)
    assert b["link_down"] == PARTS and b["stale"] == {} and b["mqtt_down_for_s"] == 40


def test_t3_never_seen_beats_link(client, clk):
    mc.mark_link_up_for_tests()
    mc._link_down_since = clk.mono - 40.0
    b = _snap(client)
    assert b["unavailable"] == {p: "no energy_wh yet" for p in PARTS} and b["link_down"] == []


def test_t3_grace_boundary_and_disabled(client, clk, monkeypatch):
    _prime(clk)
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.0)
    b = _snap(client)
    assert b["link_down"] == [] and b["mqtt_down_for_s"] == 15 and b["parts"]["today"] is not None
    monkeypatch.setattr(mc, "link_down_for_s", lambda: 15.5)
    assert _snap(client)["link_down"] == PARTS
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    b = _snap(client)
    assert b["link_down"] == [] and b["mqtt_down_for_s"] is None


# --- T4 auth / 422 / 405 ------------------------------------------------------------------------------
def test_t4_401(client, clk):
    _prime(clk)
    r = client.get(P)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer" and "parts" not in r.text
    assert client.get(P, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get(P, headers={"Authorization": TOKEN}).status_code == 401
    assert client.get(P, headers=H).status_code == 200


def test_t4_days_422_and_bounds(client, clk):
    _prime(clk)
    for q, code in (("?days=0", 422), ("?days=32", 422), ("?days=x", 422), ("?days=1", 200), ("?days=31", 200)):
        assert client.get(P + q, headers=H).status_code == code, q
    assert len(_snap(client, "?days=31")["parts"]["days"]["days"]) == 31


def test_t4_get_only(client, clk):
    for m in ("post", "put", "patch", "delete"):
        assert getattr(client, m)(P, headers=H).status_code == 405, m


def test_t4_route_uses_the_shared_dependency():
    from app.auth import require_bearer_token

    route = next(r for r in api.app.routes if getattr(r, "path", None) == P)
    assert require_bearer_token in [d.call for d in route.dependant.dependencies]
    assert route.methods == {"GET"}


# --- T5 atomic: energy_wh read once; the three parts never disagree ----------------------------------
def test_t5_snapshot_is_atomic(clk, monkeypatch):
    from app import energy_snapshot as es

    monkeypatch.setattr(mc, "_lock", asyncio.Lock())
    _prime(clk)
    seen_vals = []
    real = {}
    from app import energy_days as edays
    from app import energy_hours as eh

    for mod, name in ((et, "snapshot_today"), (eh, "snapshot_hours"), (edays, "snapshot_days")):
        real[name] = getattr(mod, name)
        monkeypatch.setattr(mod, name, (lambda n: lambda v, *a: (seen_vals.append((n, v)), real[n](v, *a))[1])(name))

    async def run():
        stop = False

        async def writer():
            v = 6288231.0
            while not stop:
                async with mc._lock:
                    mc._last_energy_wh = v
                    await asyncio.sleep(0)
                v = 6288232.0 if v == 6288231.0 else 6288231.0
                await asyncio.sleep(0)

        t = asyncio.create_task(writer())
        for _ in range(100):
            seen_vals.clear()
            await es.get_mystique_energy_snapshot(7)
            assert len({v for _, v in seen_vals}) == 1 and {n for n, _ in seen_vals} == {"snapshot_today", "snapshot_hours", "snapshot_days"}, seen_vals
            await asyncio.sleep(0)
        stop = True
        await t

    asyncio.run(run())


# --- T6 every existing GET byte-identical to main 6737dbf ---------------------------------------------
def test_t6_existing_responses_byte_identical():
    raw = (ROOT / "tests/fixtures/v119_existing_golden.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "75b92a819a793323df46923467ce219cd0613dbedc7d6d01430e754178b71f48"
    golden = json.loads(raw)
    assert golden["_source"] == "magneto-api 6737dbf" and golden["unfrozen"] == []
    assert g19.existing_gets(api.app) == golden["routes"] and len(golden["routes"]) == 49
    assert "/telemetry/mystique/snapshot" in golden["routes"] and P not in golden["routes"]
    now = g19.dump(TestClient(api.app), TOKEN)
    for k in ("docs|/docs", "docs|/docs/oauth2-redirect", "docs|/redoc"):  # v1.43: docs off (fixture keeps 200)
        assert now[k] == [404, "application/json", None]
        now[k] = golden["bodies"][k]
    diff = [k for k in golden["bodies"] if golden["bodies"][k] != now.get(k)]
    assert diff == [] and set(now) == set(golden["bodies"]), diff[:5]


def test_t6_openapi_only_new_path_and_version_differ():
    raw = (ROOT / "tests/fixtures/v119_openapi_main.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "f394bd67cf036b3df34580892018451408739db3826733324d7a4d623285909a"
    main = json.loads(raw)
    now = TestClient(api.app).get("/openapi.json", headers=H).json()
    assert main["info"] == {"title": "magneto-api", "version": "0.104.0"}
    assert now["info"] == {"title": "magneto-api", "version": api.app.version}  # v1.21
    assert set(now["paths"]) - set(main["paths"]) == {P, "/telemetry/mystique/energy/midnights", "/state/persist", "/telemetry/mystique/power/recent", "/telemetry/sabretooth/relays", "/control/sabretooth/relays/{rid}", "/telemetry/sabretooth/link-health", "/telemetry/leaves/age", "/telemetry/sabretooth/dht/stats", "/telemetry/mystique/energy/cost", "/telemetry/mystique/power/continuity", "/telemetry/mystique/power/stats", "/telemetry/mystique/energy/months", "/telemetry/mystique/energy/months/cost", "/telemetry/mystique/energy/window", "/telemetry/mystique/energy/weeks", "/telemetry/mystique/energy/weeks/cost", "/telemetry/mystique/energy/window/cost", "/telemetry/mystique/energy/daily", "/telemetry/mystique/energy/daily/cost", "/telemetry/sabretooth/dht/history", "/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger"} and set(main["paths"]) <= set(now["paths"])
    for p in main["paths"]:
        assert now["paths"][p] == main["paths"][p], p
    rest = lambda d: {k: v for k, v in d.items() if k not in ("info", "paths")}
    assert rest(now) == rest(main)


# --- T7 pins --------------------------------------------------------------------------------------------
def test_t7_pins():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")    # v1.21
    assert re.search(r'^version = "0\.11\.0"$', (ROOT / "pyproject.toml").read_text(), re.M)
    writes = sorted([r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}])
    assert writes == ["/control/sabretooth/relays/{rid}"]  # v1.36 R3
    sha = lambda p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
    assert sha("requirements.txt") == "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de"
    assert sha("requirements-dev.txt") == "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97"
    for f, h in BUILDERS.items():
        assert sha(f) == h, f  # the three builders and the cache are untouched
    src = (ROOT / "app/mqtt_cache.py").read_text() + (ROOT / "app/energy_snapshot.py").read_text()
    topics = sorted(set(re.findall(r'"(qe/[^"]+)"', src)))
    assert len(topics) == 36  # v1.27: 33 literals + the relay/{rid}/state template (16 exact subs)
    assert all(t.startswith("qe/asteroid-m/") or t == "qe/apocalypse/status" for t in topics)
    # v1.36: command /set lives in relay_command.py (not in this concat). Keep publish/wildcards out of main+cache.
    blob = (ROOT / "app/main.py").read_text() + src
    assert not re.search(r"\.publish\(|relay/(\+|#)|will=", blob)
    assert "/set" not in (ROOT / "app/mqtt_cache.py").read_text()


BUILDERS = {
    "app/energy_today.py": "1deac6c68535a2ec3df88ca2bb8b6fce24b77bf884b472b5dbae18c3a0dda078",
    "app/energy_hours.py": "11ef02b7b5c558d9f0ec90fa290e5b871e604f34f3d8dd81e0761e710d7e10dd",
    "app/energy_days.py": "d1f67413901ff570630cb5174715279b13e15325b8c41ba9209835667903810b",
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",  # v1.36: identifier=magneto-api on SubscribeOnlyClient; v1.44: + Sabretooth link-health hooks; v1.50: + live counts and DHT stats hooks; v1.57: sabretooth close-only; v1.58: + continuity snapshot getter; v1.61: + power stats snapshot getter
}


def test_t5_one_value_for_all_parts_even_if_ingest_moves_mid_build(clk, monkeypatch):
    """A live energy_wh landing while the builders run must not split the parts (value read once)."""
    from app import energy_days as edays
    from app import energy_hours as eh
    from app import energy_snapshot as es

    _prime(clk)
    got = []
    real_t, real_h, real_d = et.snapshot_today, eh.snapshot_hours, edays.snapshot_days

    def today(v):
        got.append(("today", v))
        mc._last_energy_wh = (mc._last_energy_wh or 0.0) + 7.0  # ingest moves on mid-build
        return real_t(v)

    monkeypatch.setattr(et, "snapshot_today", today)
    monkeypatch.setattr(eh, "snapshot_hours", lambda v: (got.append(("hours", v)), real_h(v))[1])
    monkeypatch.setattr(edays, "snapshot_days", lambda v, n: (got.append(("days", v)), real_d(v, n))[1])
    asyncio.run(es.get_mystique_energy_snapshot(7))
    # hours / days call energy_today internally too: every call, any name, sees the one value
    assert {n for n, _ in got} == {"today", "hours", "days"} and len({v for _, v in got}) == 1, got
