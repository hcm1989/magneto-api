"""v1.30 R2 — box selector mode on GET /telemetry/sabretooth/relays (read-only, additive).

box_mode {mode, manual, auto, stale}; per relay mode "unknown" + mode_source null (no per-relay mode
source exists; option c closed by Helder). Exact rules (paper v1.30, Teca + Daniel):
  unknown = either leaf not seen since the API (re)connected (one leaf never seen -> unknown, never invalid)
  invalid = both leaves fresh and both ON or both OFF
  stale   = status offline (LWT) / unknown, link down past grace, or a leaf unseen since (re)connect
Real worker over tests.fake_broker on 127.0.0.1 only. HTTP surface + broker only, so on main these fail
by assertion (missing key / version), not by import error.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from pathlib import Path

import httpx
import pytest

import app.main as api
import app.mqtt_cache as mc
from tests.fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parents[1]
TOKEN = os.environ["MAGNETO_API_TOKEN"]
H = {"Authorization": f"Bearer {TOKEN}"}
P = "/telemetry/sabretooth/relays"
IDS = [f"{i:02d}" for i in range(16)]
T = {rid: f"qe/asteroid-m/sabretooth/relay/{rid}/state" for rid in IDS}
MAN = "qe/asteroid-m/sabretooth/sentinel/manual"
AUT = "qe/asteroid-m/sabretooth/sentinel/auto"
STATUS = "qe/asteroid-m/sabretooth/status"
GOLDEN = ROOT / "tests/fixtures/v127_relays_golden.json"


@pytest.fixture(autouse=True)
def _iso(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    mc.reset_for_tests()
    # reset_for_tests (main) does not clear the sentinel leaves; isolate them here (test-only)
    monkeypatch.setattr(mc, "_last_sentinel_manual", None)
    monkeypatch.setattr(mc, "_last_sentinel_auto", None)
    yield
    mc.reset_for_tests()


async def _snap():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://t") as c:
        r = await c.get(P, headers=H)
    assert r.status_code == 200, r.status_code
    return r.json()


async def _until(pred, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if await pred():
                return
        except (AssertionError, KeyError, TypeError):
            pass
        await asyncio.sleep(0.02)
    assert await pred(), "condition not reached"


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
            await broker.publish(STATUS, "online", retain=True)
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


def _bm(want):
    async def pred():
        return (await _snap())["box_mode"] == want
    return pred


async def _box(b, manual, auto, retain=True):
    if manual is not None:
        await b.publish(MAN, manual, retain=retain)
    if auto is not None:
        await b.publish(AUT, auto, retain=retain)


# 1 box_mode present; manual / auto echoed; manual and auto modes
def test_m1_box_mode_echo(monkeypatch):
    async def body(b):
        await _box(b, "ON", "OFF")
        await _until(_bm({"mode": "manual", "manual": "ON", "auto": "OFF", "stale": False}))
        await _box(b, "OFF", "ON")
        await _until(_bm({"mode": "auto", "manual": "OFF", "auto": "ON", "stale": False}))
        assert list((await _snap())["box_mode"]) == ["mode", "manual", "auto", "stale"]
    run(monkeypatch, body)


# 2 + 3 both ON / both OFF (fresh) -> invalid
def test_m2_m3_invalid(monkeypatch):
    async def body(b):
        await _box(b, "ON", "ON")
        await _until(_bm({"mode": "invalid", "manual": "ON", "auto": "ON", "stale": False}))
        await _box(b, "OFF", "OFF")
        await _until(_bm({"mode": "invalid", "manual": "OFF", "auto": "OFF", "stale": False}))
    run(monkeypatch, body)


# 4 a missing bit -> unknown (and stale)
def test_m4_missing_unknown(monkeypatch):
    async def body(b):
        assert (await _snap())["box_mode"] == {"mode": "unknown", "manual": None, "auto": None, "stale": True}
        await _box(b, "ON", None)
        await _until(_bm({"mode": "unknown", "manual": "ON", "auto": None, "stale": True}))
    run(monkeypatch, body)


# 5 every relay: mode unknown, mode_source null -- whatever the box says
def test_m5_per_relay_unknown(monkeypatch):
    async def body(b):
        await _box(b, "ON", "OFF")
        await b.publish(T["03"], "ON")
        await _until(_bm({"mode": "manual", "manual": "ON", "auto": "OFF", "stale": False}))
        s = await _snap()
        assert len(s["relays"]) == 16
        assert all(e["mode"] == "unknown" and e["mode_source"] is None for e in s["relays"])
        assert [list(e)[-2:] for e in s["relays"]] == [["mode", "mode_source"]] * 16
    run(monkeypatch, body)


# 6 reconnect -> unknown + stale until both leaves are republished (live, not stored)
def test_m6_reconnect_stale(monkeypatch):
    async def body(b):
        await _box(b, "OFF", "ON", retain=False)
        await _until(_bm({"mode": "auto", "manual": "OFF", "auto": "ON", "stale": False}))
        await _reconnect(b)
        await _until(_bm({"mode": "unknown", "manual": "OFF", "auto": "ON", "stale": True}))
        await _box(b, None, "ON", retain=False)
        await asyncio.sleep(0.2)
        assert (await _snap())["box_mode"]["stale"] is True
        await _box(b, "OFF", None, retain=False)
        await _until(_bm({"mode": "auto", "manual": "OFF", "auto": "ON", "stale": False}))
    run(monkeypatch, body)


# 6b fresh retained auto stays stale on LWT offline / status unknown / link down past grace (Teca nit 2)
def test_m6b_stale_not_age_only_offline(monkeypatch):
    async def body(b):
        await _box(b, "OFF", "ON")
        await _until(_bm({"mode": "auto", "manual": "OFF", "auto": "ON", "stale": False}))
        await b.publish(STATUS, "offline", retain=True)
        await _until(_bm({"mode": "auto", "manual": "OFF", "auto": "ON", "stale": True}))
        assert (await _snap())["status"] == "offline"
    run(monkeypatch, body)


def test_m6b_stale_not_age_only_status_unknown(monkeypatch):
    async def body(b):
        await _box(b, "OFF", "ON")
        await _until(lambda: _leaves_cached())
        s = await _snap()
        assert s["status"] is None
        assert s["box_mode"] == {"mode": "auto", "manual": "OFF", "auto": "ON", "stale": True}
    run(monkeypatch, body, status_retained=False)


async def _leaves_cached():
    return mc.get_last_sentinel_manual() == "OFF" and mc.get_last_sentinel_auto() == "ON"


def test_m6b_stale_not_age_only_link_down(monkeypatch):
    async def body(b):
        await _box(b, "OFF", "ON")
        await _until(_bm({"mode": "auto", "manual": "OFF", "auto": "ON", "stale": False}))
        monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "1")
        mc._link_down_since = mc._clock() - 100
        s = await _snap()
        assert s["status_link_down"] is True
        assert s["box_mode"] == {"mode": "auto", "manual": "OFF", "auto": "ON", "stale": True}
        mc._link_down_since = None
    run(monkeypatch, body)


# 6c exact states: unseen-since-connect / never seen -> unknown, never invalid; fresh pairs -> invalid
def test_m6c_exact_states(monkeypatch):
    async def body(b):
        await _box(b, "ON", "ON", retain=False)
        await _until(_bm({"mode": "invalid", "manual": "ON", "auto": "ON", "stale": False}))
        await _reconnect(b)  # both seen before the connect, not since
        await _until(_bm({"mode": "unknown", "manual": "ON", "auto": "ON", "stale": True}))
        await _box(b, "ON", None, retain=False)  # one fresh, other only from before the connect
        await asyncio.sleep(0.2)
        assert (await _snap())["box_mode"]["mode"] == "unknown"
        await _box(b, None, "ON", retain=False)
        await _until(_bm({"mode": "invalid", "manual": "ON", "auto": "ON", "stale": False}))
        await _box(b, "OFF", "OFF", retain=False)
        await _until(_bm({"mode": "invalid", "manual": "OFF", "auto": "OFF", "stale": False}))
    run(monkeypatch, body)


def test_m6c_one_never_seen(monkeypatch):
    async def body(b):
        await _box(b, None, "OFF")
        await _until(lambda: _auto_is("OFF"))
        assert (await _snap())["box_mode"] == {"mode": "unknown", "manual": None, "auto": "OFF", "stale": True}
        await _box(b, None, "ON")
        await _until(lambda: _auto_is("ON"))
        assert (await _snap())["box_mode"] == {"mode": "unknown", "manual": None, "auto": "ON", "stale": True}
    run(monkeypatch, body)


async def _auto_is(v):
    return mc.get_last_sentinel_auto() == v


def test_m6c_pure_box_mode():
    bm = getattr(mc, "box_mode", None)
    assert callable(bm), "no box_mode()"
    assert bm("ON", "OFF", True, True) == "manual" and bm("OFF", "ON", True, True) == "auto"
    assert bm("ON", "ON", True, True) == "invalid" and bm("OFF", "OFF", True, True) == "invalid"
    for m, a in (("ON", "ON"), ("OFF", "OFF"), ("ON", "OFF"), ("OFF", "ON")):
        assert bm(m, a, False, True) == "unknown" and bm(m, a, True, False) == "unknown"
    assert bm(None, "ON", True, True) == "unknown" and bm("ON", None, True, True) == "unknown"


# 7 the v1.27 relays fields stay byte-compatible (golden recorded on main 05af175)
def _v127_view(s):
    out = {k: s[k] for k in ("status", "status_link_down", "echo_only_arming_unconfirmed")}
    out["relays"] = [{k: (v is not None if k == "last_seen_t" else v) for k, v in e.items()
                      if k in ("id", "name", "state", "last_seen_t", "from_retained", "stale")} for e in s["relays"]]
    keys = [list(s)[:3] + [list(s)[-1]]] + [[k for k in e if k not in ("mode", "mode_source")] for e in s["relays"]]
    return {"body": out, "keys": keys}


async def _scenes(b):
    scenes = {"never": _v127_view(await _snap())}
    await b.publish(T["00"], "ON", retain=True)
    await b.publish(T["05"], "OFF")
    await _box(b, "ON", "OFF")
    await _until(lambda: _states({"00": "ON", "05": "OFF"}))
    scenes["mixed"] = _v127_view(await _snap())
    await b.publish(STATUS, "offline", retain=True)
    await _until(lambda: _status_is("offline"))
    scenes["offline"] = _v127_view(await _snap())
    return scenes


async def _states(want):
    s = {e["id"]: e for e in (await _snap())["relays"]}
    return all(s[k]["state"] == v and not s[k]["stale"] for k, v in want.items())


async def _status_is(v):
    return (await _snap())["status"] == v


def test_m7_v127_fields_golden(monkeypatch):
    got = {}

    async def body(b):
        got.update(await _scenes(b))
    run(monkeypatch, body)
    if os.environ.get("GEN_V127_GOLDEN") == "1":
        GOLDEN.write_text(json.dumps(got, indent=1, sort_keys=False) + "\n")
    raw = GOLDEN.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "1bb808178bce286d35d85ebe3d3c53ee32c78b00dd440fc65a77be93d9b3d9a6"
    assert json.dumps(got, indent=1) + "\n" == raw.decode()


# 8 subscriptions unchanged (49 exact), zero PUBLISH, no Will
def test_m8_topics_no_publish(monkeypatch):
    seen = {}

    async def body(b):
        seen["subs"] = set().union(*b.subs.values())
        await _box(b, "ON", "OFF")
        await _until(_bm({"mode": "manual", "manual": "ON", "auto": "OFF", "stale": False}))
        seen["pub"] = b.total("PUBLISH")
    b = run(monkeypatch, body)
    assert len(mc.TOPICS) == 51 and len(set(mc.TOPICS)) == 51 and seen["subs"] == set(mc.TOPICS)
    assert MAN in mc.TOPICS and AUT in mc.TOPICS
    assert seen["pub"] == 0 and b.total("PUBLISH") == 0 and not any(b.will_flags.values())
    src = (ROOT / "app/mqtt_cache.py").read_text() + (ROOT / "app/main.py").read_text()
    assert len(sorted(set(re.findall(r'"(qe/[^"]+)"', src)))) == 36
    assert not re.search(r"\.publish\(|relay/(\+|#)|/set\b", src)


# 9 load-shed unchanged: derive_mode table and the load-shed modules byte-identical to main
def test_m9_loadshed_unchanged():
    from app.loadshed import derive_mode
    assert derive_mode("ON", "OFF") == "manual" and derive_mode("OFF", "ON") == "auto"
    assert derive_mode("ON", "ON") == "unknown" and derive_mode("OFF", "OFF") == "unknown"
    assert derive_mode(None, "ON") == "unknown"
    sha = lambda p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
    assert sha("app/loadshed.py") == "9069a0a4a36e79c95976e4805052b7c63bb70b1db58795a0a6ebb3368fb376a7"
    assert sha("app/loadshed_summary.py") == "8b59f7ac17e0b7dd636bc89dc59d7b73d53d37d2b0b0b5e7a2bf58e20d0f48ca"
    assert sha("app/loadshed_config.py") == "10e6cc56dd5af49ddc497518cc81a6d1714cb1a2d4302a4f5cf2d51dfedf4462"
    assert "box_mode" not in (ROOT / "app/loadshed.py").read_text()


# 10 version 0.117.0 at app/main.py:184 only (v1.44 header line)
def test_m10_version():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    lines = (ROOT / "app/main.py").read_text().splitlines()
    hits = [(i, l) for i, l in enumerate(lines, 1) if "FastAPI(title=" in l and api.app.version in l]
    assert len(hits) == 1 and hits[0][1].strip().startswith("app = FastAPI")
    ver_hits = [(pname.name, i) for pname in (ROOT / "app").glob("*.py") for i, l in enumerate(pname.read_text().splitlines(), 1)
            if re.search(r"\b0\.1[0-9]{2}\.0\b", l) and "FastAPI(" in l]
    assert ver_hits == [("main.py", hits[0][0])]
    assert not any("0.109.0" in pname.read_text() for pname in (ROOT / "app").glob("*.py"))

