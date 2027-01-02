"""v1.44 — GET /telemetry/sabretooth/link-health (paper 0cf1c924 §7.1, tests 1–21).

Tracker tests use a fake monotonic + wall clock. Worker-path tests feed _Msg(topic, payload,
retain) through the real mqtt_worker (fake-client pattern of tests/test_ingest_health.py:60-92),
so they pass the real gate in the STATUS branch. Tests 19/20 use tests/fake_broker.py
(127.0.0.1 only). Never the Pi, never the live broker.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import statistics
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient

from app import energy_today as et
from app import main as api
from app import mqtt_cache as mc
from app import state_persist as sp
from app.sabretooth_link import RING_CAP, SabretoothLinkTracker
from fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parents[1]
TOK = "ci-dummy-token-not-a-secret"
AUTH = {"Authorization": f"Bearer {TOK}"}
PATH = "/telemetry/sabretooth/link-health"
STATUS = "qe/asteroid-m/sabretooth/status"
TZ = ZoneInfo("Europe/Lisbon")
W0 = 1_793_000_000.0  # fake wall epoch (2026-10-26)
M0 = 10_000.0  # fake monotonic start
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


# --- helpers ---------------------------------------------------------------------------------

class Clk:
    """Fake clocks: mono for durations, wall for display (can jump independently)."""

    def __init__(self) -> None:
        self.mono = M0
        self.wall = W0

    def adv(self, s: float) -> None:
        self.mono += s
        self.wall += s


def _tracker(clk: Clk, *, up: bool = True, cap: int = RING_CAP) -> SabretoothLinkTracker:
    t = SabretoothLinkTracker(clk.mono, clk.wall, cap=cap)
    if up:
        t.on_api_link_up(clk.mono, clk.wall)
    return t


def _st(t, clk, value, *, retain=False, first=False):
    t.on_status(value, retain, first, clk.mono, clk.wall)


def _snap(t, clk, *, down_for=None, grace=15.0):
    return t.snapshot(clk.mono, clk.wall, down_for, grace, TZ)


def _trans(b):
    return b["totals"]["online_to_offline"] + b["totals"]["offline_to_online"]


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
    """One real mqtt_worker session: link up, msgs, then the session ends (link down)."""
    stop = asyncio.Event()
    monkeypatch.setattr(mc.aiomqtt, "Client", _make_client(msgs, stop))
    asyncio.run(asyncio.wait_for(mc.mqtt_worker(stop), 15))


def _get():
    r = TestClient(api.app).get(PATH, headers=AUTH)
    assert r.status_code == 200, r.text
    return r.json()


# --- 1–6, 16: worker path (real STATUS gate) ---------------------------------------------------

# 1 first retained online after start = baseline
def test_01_first_retained_online_is_baseline(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True)])
    b = _get()
    assert b["schema_version"] == 1 and b["topic"] == STATUS
    assert b["state"] == "online" and b["stale_reason"] is None  # link down < grace (60 s)
    assert b["last_known_state"] == "online"
    assert b["since"] is None and b["since_t"] is None and b["since_s"] is None
    assert b["observed_since"] is not None
    assert _trans(b) == 0 and b["totals"]["baseline_messages"] == 1
    assert b["last_live_message_at"] is None  # retained never stamps live
    assert b["counter"]["memory_only"] is True and b["counter"]["reset_on_restart"] is True
    assert b["counter"]["first_status_at"] is not None


# 2 first message since connect with retain=0 (broker dropped the flag) = still a baseline
def test_02_first_since_connect_retain0_is_baseline(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "offline", retain=False)])
    b = _get()
    assert b["last_known_state"] == "offline" and b["since"] is None
    assert _trans(b) == 0 and b["totals"]["baseline_messages"] == 1
    assert b["last_live_message_at"] is not None  # retain=0 is a live stamp (existing _live_wall_at)


# 3 API reconnect: retained online again -> 0 transitions, 1 disconnect, no flap
def test_03_api_reconnect_no_flap(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True)])  # ends with _mark_link_down
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True)])
    b = _get()
    assert _trans(b) == 0 and b["totals"]["repeat_online"] == 0
    assert b["totals"]["baseline_messages"] == 2 and b["totals"]["changed_across_api_gap"] == 0
    # two sessions ended (up->down twice); the boot "down before first connect" is not one
    assert b["api_mqtt"]["disconnects_total"] == 2 and b["api_mqtt"]["disconnects_24h"] == 2
    assert b["api_mqtt"]["link"] == "down"


def test_03b_link_hooks_direct():
    mc._mark_link_up()
    mc._st_link.on_status("online", True, True, mc._clock(), 0.0)
    mc._mark_link_down()
    mc._mark_link_down()  # a retry while down keeps the first-failure time: not counted again
    mc._mark_link_up()
    mc._st_link.on_status("online", True, True, mc._clock(), 0.0)
    assert mc._st_link.disconnects_total == 1
    assert mc._st_link.online_to_offline == 0 and mc._st_link.offline_to_online == 0


# 4 changed across gap: online, gap, retained offline -> 0 transitions, changed_across_api_gap 1
def test_04_changed_across_gap(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True)])
    _run_worker(monkeypatch, [_Msg(STATUS, "offline", retain=True)])
    b = _get()
    assert _trans(b) == 0 and b["totals"]["changed_across_api_gap"] == 1
    assert b["last_known_state"] == "offline" and b["since"] is None


# 5 duplicates
def test_05_duplicates(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "offline", retain=True), _Msg(STATUS, "online"),
                              _Msg(STATUS, "online"), _Msg(STATUS, "offline"), _Msg(STATUS, "offline")])
    b = _get()
    assert b["totals"]["repeat_online"] == 1 and b["totals"]["repeat_offline"] == 1
    assert b["totals"]["offline_to_online"] == 1 and b["totals"]["online_to_offline"] == 1

    clk = Clk()
    t = _tracker(clk)
    _st(t, clk, "online", retain=True, first=True)
    _st(t, clk, "online")
    _st(t, clk, "online")
    _st(t, clk, "offline")
    clk.adv(1)
    _st(t, clk, "offline")
    _st(t, clk, "offline")
    s = _snap(t, clk)
    assert s["totals"]["repeat_online"] == 2 and s["totals"]["repeat_offline"] == 2


# 6 live online right after a retained online, same connect -> repeat_online 1, 0 transitions
def test_06_live_online_after_retained_online(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True), _Msg(STATUS, "online", retain=False)])
    b = _get()
    assert b["totals"]["repeat_online"] == 1 and _trans(b) == 0
    assert b["since"] is None and b["since_s"] is None
    assert b["totals"]["baseline_messages"] == 1


# 16 bad payload
def test_16_bad_payload(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True), _Msg(STATUS, "ONLINE"), _Msg(STATUS, "")])
    b = _get()
    assert b["totals"]["rejected_payloads"] == 2
    assert b["last_known_state"] == "online" and _trans(b) == 0
    assert mc._last_status == "online"


# --- 7–15: tracker (fake clocks) ----------------------------------------------------------------

# 7 flap burst: 50 pairs in 60 s -> exactly 50 + 50 (no debounce)
def test_07_flap_burst_no_debounce():
    clk = Clk()
    t = _tracker(clk)
    _st(t, clk, "online", retain=True, first=True)
    for _ in range(50):
        clk.adv(0.6)
        _st(t, clk, "offline")
        clk.adv(0.6)
        _st(t, clk, "online")
    s = _snap(t, clk)
    assert s["totals"]["online_to_offline"] == 50 and s["totals"]["offline_to_online"] == 50
    assert s["windows"]["1h"]["online_to_offline"] == 50 and s["windows"]["1h"]["offline_to_online"] == 50
    assert s["windows"]["24h"]["sessions"]["complete"] == 49


# 8 windows: flips at now-100, now-3700, now-86500 -> 1 in 1h, 2 in 24h; third pruned
def test_08_windows():
    clk = Clk()
    t = _tracker(clk)
    _st(t, clk, "online", retain=True, first=True)
    clk.adv(100)
    _st(t, clk, "offline")  # now-86500
    clk.adv(86500 - 3700)
    _st(t, clk, "online")  # now-3700
    clk.adv(3600)
    _st(t, clk, "offline")  # now-100
    clk.adv(100)
    s = _snap(t, clk)
    assert s["windows"]["1h"]["online_to_offline"] + s["windows"]["1h"]["offline_to_online"] == 1
    assert s["windows"]["24h"]["online_to_offline"] + s["windows"]["24h"]["offline_to_online"] == 2
    assert all(m >= clk.mono - 86400 for m, _w, _k in t.ring)  # the now-86500 flip was pruned
    assert s["totals"]["online_to_offline"] == 2 and s["totals"]["offline_to_online"] == 1
    w24 = s["windows"]["24h"]
    # state before the 24 h window start comes from the folded (pruned) entries: offline
    assert w24["offline_s"] == pytest.approx(86400 - 3700 + 100, abs=0.05)
    assert w24["online_s"] == pytest.approx(3600, abs=0.05) and w24["unknown_s"] == pytest.approx(0, abs=0.05)
    assert w24["complete"] is True


# 9 across the counter start
def test_09_across_counter_start():
    clk = Clk()
    t = _tracker(clk)
    clk.adv(100)
    _st(t, clk, "online", retain=True, first=True)
    clk.adv(500)
    s = _snap(t, clk)
    assert s["counter"]["uptime_s"] == 600.0
    for name, ws in (("1h", 3600), ("24h", 86400)):
        w = s["windows"][name]
        assert w["window_s"] == ws and w["covered_s"] == 600.0 and w["complete"] is False
        assert w["unknown_s"] >= ws - 600
        assert w["online_s"] == 500.0  # the 100 s before the first status is unknown, never online
        assert w["unknown_s"] == ws - 500


# 10 sums, including API gaps
def test_10_sums_with_gaps():
    clk = Clk()
    t = _tracker(clk)
    _st(t, clk, "online", retain=True, first=True)
    clk.adv(123.456)
    _st(t, clk, "offline")
    clk.adv(7.77)
    t.on_api_link_down(clk.mono, clk.wall)
    clk.adv(33.3)
    t.on_api_link_up(clk.mono, clk.wall)
    clk.adv(0.05)
    _st(t, clk, "online", retain=True, first=True)
    clk.adv(4000.04)
    s = _snap(t, clk)
    for name in ("1h", "24h"):
        w = s["windows"][name]
        assert abs(w["online_s"] + w["offline_s"] + w["unknown_s"] - w["window_s"]) < 1e-6, (name, w)
    w = s["windows"]["24h"]
    assert w["api_link_down_s"] == pytest.approx(33.3, abs=0.06)
    assert w["offline_s"] == pytest.approx(7.8, abs=0.06)
    assert s["windows"]["1h"]["api_link_down_s"] == 0.0


# 11 sessions
def test_11_sessions():
    clk = Clk()
    t = _tracker(clk)
    _st(t, clk, "online", retain=True, first=True)  # baseline online: its session is left out
    clk.adv(50)
    _st(t, clk, "offline")
    s = _snap(t, clk)["windows"]["24h"]["sessions"]
    assert s == {"complete": 0, "last_s": None, "min_s": None, "median_s": None, "max_s": None}

    lengths = []

    def session(n):
        clk.adv(5)
        _st(t, clk, "online")
        clk.adv(n)
        _st(t, clk, "offline")
        lengths.append(n)

    session(10)
    s = _snap(t, clk)["windows"]["24h"]["sessions"]
    assert s["complete"] == 1 and s["last_s"] == s["min_s"] == s["median_s"] == s["max_s"] == 10.0
    session(30)
    s = _snap(t, clk)["windows"]["24h"]["sessions"]
    assert s["complete"] == 2 and s["median_s"] == 20.0 and s["last_s"] == 30.0
    session(15)
    s = _snap(t, clk)["windows"]["24h"]["sessions"]
    assert s["complete"] == 3 and s["median_s"] == 15.0 == statistics.median(lengths)
    assert s["min_s"] == 10.0 and s["max_s"] == 30.0 and s["last_s"] == 15.0
    # a session that crosses an API gap is left out
    clk.adv(5)
    _st(t, clk, "online")
    clk.adv(5)
    t.on_api_link_down(clk.mono, clk.wall)
    clk.adv(5)
    t.on_api_link_up(clk.mono, clk.wall)
    _st(t, clk, "online", retain=True, first=True)
    clk.adv(5)
    _st(t, clk, "offline")
    s = _snap(t, clk)["windows"]["24h"]["sessions"]
    assert s["complete"] == 3 and s["last_s"] == 15.0
    # a session ending > 24 h ago drops out of the 24 h stats
    clk.adv(86400)
    assert _snap(t, clk)["windows"]["24h"]["sessions"]["complete"] == 0


# 12 restart reset + state.json has no new key
def test_12_restart_reset_and_state_json(monkeypatch, tmp_path):
    _run_worker(monkeypatch, [_Msg(STATUS, "offline", retain=True), _Msg(STATUS, "online")])
    b0 = _get()
    assert b0["totals"]["offline_to_online"] == 1
    boot0 = b0["counter"]["boot_t"]
    path = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    assert mc.save_state_now_sync()
    saved = json.loads(path.read_text())
    assert saved["schema_version"] == 1
    # c7aa47f keys only (build_state_payload at c7aa47f gives these four after a reset)
    assert sorted(mc.build_state_payload()) == ["boot_t", "events", "leaves", "power_history"]
    assert set(saved) <= {"schema_version", "saved_at", "boot_t", "events", "leaves", "power_history",
                          "energy_day", "energy_hours", "energy_days", "loadshed_summary"}, sorted(saved)
    blob = json.dumps(saved)
    for k in ("link_health", "link-health", "sabretooth_link", "online_to_offline", "repeat_online"):
        assert k not in blob
    monkeypatch.delenv("MAGNETO_STATE_PATH")
    import time as _t

    _t.sleep(0.01)
    mc.reset_for_tests()
    b1 = _get()
    assert all(v == 0 for v in b1["totals"].values())
    assert b1["counter"]["boot_t"] != boot0 and b1["state"] == "unknown"
    assert b1["stale_reason"] == "never_seen" and b1["ring"]["kept"] == 0


# 13 cap
def test_13_cap_truncates_but_totals_exact():
    clk = Clk()
    t = _tracker(clk)
    _st(t, clk, "online", retain=True, first=True)
    for i in range(8200):
        clk.adv(1)
        _st(t, clk, "offline" if i % 2 == 0 else "online")
    s = _snap(t, clk)
    assert s["ring"] == {"cap": 8192, "kept": 8192, "truncated_24h": True}
    assert s["windows"]["24h"]["complete"] is False
    assert s["totals"]["online_to_offline"] == 4100 and s["totals"]["offline_to_online"] == 4100
    # the 1 h window lost nothing to the cap (the dropped entries are > 1 h old)
    assert s["windows"]["1h"]["online_to_offline"] + s["windows"]["1h"]["offline_to_online"] == 3600


# 14 monotonic: wall jumps do not change durations; ISO shows the wall value
def test_14_monotonic_wall_jumps():
    def run(jumps: bool):
        clk = Clk()
        t = _tracker(clk)
        _st(t, clk, "online", retain=True, first=True)
        clk.adv(10)
        _st(t, clk, "offline")
        if jumps:
            clk.wall -= 3600
        clk.adv(20)
        _st(t, clk, "online")
        if jumps:
            clk.wall += 7200
        clk.adv(40)
        _st(t, clk, "offline")
        clk.adv(5)
        return t, clk, _snap(t, clk)

    _, _, a = run(False)
    _, clk, b = run(True)
    assert b["since_s"] == a["since_s"] == 5.0
    assert b["windows"]["1h"]["offline_s"] == a["windows"]["1h"]["offline_s"] == 25.0
    assert b["windows"]["24h"]["sessions"] == a["windows"]["24h"]["sessions"]
    assert b["windows"]["24h"]["sessions"]["last_s"] == 40.0
    assert b["since_t"] == pytest.approx(clk.wall - 5)
    assert b["since"] == datetime.fromtimestamp(b["since_t"], TZ).isoformat(timespec="seconds")
    assert b["since"] != a["since"]


# 15 stale rule
def test_15_stale_rule():
    clk = Clk()
    t = _tracker(clk)
    assert t.state(None, 15) == ("unknown", "never_seen")
    assert t.state(100.0, 15) == ("unknown", "never_seen")  # rule 1 first
    _st(t, clk, "online", retain=True, first=True)
    assert t.state(None, 15) == ("online", None)
    t.on_api_link_down(clk.mono, clk.wall)
    assert t.state(14.9, 15) == ("online", None)  # inside grace: last known
    assert t.state(15.0, 15) == ("stale", "api_mqtt_link_down")
    assert t.state(0.0, 0) == ("stale", "api_mqtt_link_down")  # grace <= 0: at once
    assert t.state(0.0, -1) == ("stale", "api_mqtt_link_down")
    t.on_api_link_up(clk.mono, clk.wall)
    assert t.state(None, 15) == ("stale", "not_seen_since_reconnect")
    _st(t, clk, "offline", retain=True, first=True)
    assert t.state(None, 15) == ("offline", None)
    s = _snap(t, clk, down_for=None, grace=15.0)
    assert s["state"] == "offline" and s["api_mqtt"] == {
        "link": "up", "down_for_s": None, "grace_s": 15.0, "disconnects_total": 1, "disconnects_24h": 1}


def test_15b_stale_rule_via_route(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    _run_worker(monkeypatch, [_Msg(STATUS, "online", retain=True)])
    b = _get()
    assert b["state"] == "stale" and b["stale_reason"] == "api_mqtt_link_down"
    assert b["last_known_state"] == "online" and b["api_mqtt"]["link"] == "down"
    assert b["api_mqtt"]["grace_s"] == 0.0


# --- 17–18: HTTP / OpenAPI ------------------------------------------------------------------------

DOC_LINES = [
    "v1.44: read-only Sabretooth link health from qe/asteroid-m/sabretooth/status",
    "(retained birth + LWT, QoS 1; contract v0.1 @3141b0b). Always 200 when authorized.",
    "Memory counters reset on process restart; nothing is persisted.",
    "Limit: a stray 'offline' delivered after a newer birth shows Sabretooth offline, and",
    "counts a transition, until its next birth. The LWT can arrive up to ~45 s after the loss.",
    "repeat_online depends on Sabretooth firmware publishing a birth on every connect",
    "(sabretooth src/mqtt_status.cpp:98 @c080afcd). The MQTT contract does not guarantee it.",
    "It is not a reconnect count.",
    "changed_across_api_gap is a lower bound: at least 1, possibly 0 if it flapped back.",
    "A gap that ends in the same state counts 0 even if Sabretooth flapped during it.",
]


def test_17_http_and_openapi(monkeypatch):
    c = TestClient(api.app)
    r = c.get(PATH)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = c.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = c.get(PATH, headers=AUTH)
    assert r.status_code == 200 and r.json()["schema_version"] == 1
    assert r.json()["state"] == "unknown" and r.json()["stale_reason"] == "never_seen"
    assert c.get("/openapi.json").status_code == 401
    o = c.get("/openapi.json", headers=AUTH).json()
    assert o["info"]["version"] == api.app.version and len(o["paths"]) == 77 and PATH in o["paths"]
    op = o["paths"][PATH]
    ingest = o["paths"]["/telemetry/mystique/ingest"]["get"]
    assert list(op) == ["get"] and op["get"]["parameters"] == ingest["parameters"]  # the auth header only
    sch = op["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    assert sch == {"additionalProperties": True, "type": "object",  # no response_model
                   "title": "Response Sabretooth Link Health Telemetry Sabretooth Link Health Get"}
    desc = op["get"]["description"]
    assert [ln.strip() for ln in desc.strip().splitlines()] == DOC_LINES
    main = json.loads((ROOT / "tests/fixtures/v121_openapi_main.json").read_text())
    assert o["components"] == main["components"]
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    r = c.get(PATH, headers={"Authorization": "Bearer x"})
    assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


def test_17b_shape_and_types(monkeypatch):
    _run_worker(monkeypatch, [_Msg(STATUS, "offline", retain=True), _Msg(STATUS, "online")])
    b = _get()
    assert list(b) == ["schema_version", "topic", "as_of", "as_of_t", "state", "stale_reason",
                       "last_known_state", "since", "since_t", "since_s", "observed_since",
                       "observed_since_t", "last_live_message_at", "last_live_message_at_t",
                       "counter", "windows", "totals", "api_mqtt", "ring"]
    assert set(b["windows"]) == {"1h", "24h"}
    wkeys = {"window_s", "covered_s", "complete", "online_to_offline", "offline_to_online",
             "online_s", "offline_s", "unknown_s", "api_link_down_s"}
    assert set(b["windows"]["1h"]) == wkeys and set(b["windows"]["24h"]) == wkeys | {"sessions"}
    assert set(b["totals"]) == {"online_to_offline", "offline_to_online", "repeat_online", "repeat_offline",
                                "baseline_messages", "changed_across_api_gap", "rejected_payloads"}
    assert b["ring"]["cap"] == 8192 and b["since"] is not None and b["since_s"] is not None
    assert b["as_of"].endswith(("+00:00", "+01:00"))
    assert datetime.fromisoformat(b["as_of"]).timestamp() == pytest.approx(b["as_of_t"], abs=1)
    for k in ("ip", "user", "password", "token", "client"):
        assert k not in json.dumps(b).lower()


# 18 /health unchanged (D5/D6 in tests/test_docs_auth.py also run as they are)
def test_18_health_unchanged():
    r = TestClient(api.app).get("/health")
    assert r.status_code == 200 and sorted(r.json()) == ["mqtt", "mqtt_down_for_s", "status"]
    assert "version" not in r.json()


# --- 19–20: fake broker (127.0.0.1) ---------------------------------------------------------------

# 19 TOPICS unchanged vs c7aa47f (49, same order); nothing new subscribed
def test_19_topics_unchanged():
    assert len(mc.TOPICS) == 51 and len(set(mc.TOPICS)) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA_C7AA47F
    assert mc.TOPICS.count(STATUS) == 1


async def _until(pred, timeout=5.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not pred():
        if loop.time() > end:
            raise AssertionError("timeout waiting for worker")
        await asyncio.sleep(0.001)


# 19 + 20 end to end: retained online, live offline/online, drop_clients, reconnect + replay
def test_20_end_to_end_fake_broker_zero_publish(monkeypatch):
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
        st = mc._st_link
        try:
            await asyncio.wait_for(broker.subscribed.wait(), 5)
            await _until(lambda: not mc._link_is_down())
            await broker.publish(STATUS, "online", retain=True, store=True)
            await _until(lambda: st.baseline_messages == 1)
            await broker.publish(STATUS, "offline", store=True)  # LWT
            await _until(lambda: st.online_to_offline == 1)
            await broker.publish(STATUS, "online", store=True)  # birth
            await _until(lambda: st.offline_to_online == 1)
            mid = await mc.get_sabretooth_link_snapshot()
            assert mid["state"] == "online" and mid["since"] is not None
            await broker.drop_clients()  # the API link cut
            await _until(lambda: mc._link_is_down())
            down = await mc.get_sabretooth_link_snapshot()
            assert down["api_mqtt"]["link"] == "down" and down["api_mqtt"]["disconnects_total"] == 1
            await asyncio.wait_for(broker.subscribed.wait(), 5)  # reconnect; retained online replayed
            await _until(lambda: not mc._link_is_down() and st.baseline_messages == 2)
            return broker, await mc.get_sabretooth_link_snapshot()
        finally:
            stop.set()
            await broker.drop_clients()
            await asyncio.wait_for(worker, 5)
            await broker.stop()

    broker, b = asyncio.run(run())
    t = b["totals"]
    assert (t["online_to_offline"], t["offline_to_online"]) == (1, 1)
    assert t["baseline_messages"] == 2 and t["changed_across_api_gap"] == 0 and t["repeat_online"] == 0
    assert b["state"] == "online" and b["stale_reason"] is None and b["since"] is None
    assert b["api_mqtt"]["link"] == "up" and b["api_mqtt"]["disconnects_total"] == 1
    assert b["windows"]["1h"]["online_to_offline"] == 1 and b["windows"]["1h"]["api_link_down_s"] > 0
    # 19: zero PUBLISH from magneto-api, no Will, exact topics only, nothing beyond TOPICS
    assert broker.counts and broker.total("PUBLISH") == 0, dict(broker.counts)
    assert broker.total("CONNECT") >= 2 and broker.total("SUBSCRIBE") >= 2
    assert not any(broker.will_flags.values())
    assert set(broker.counts) == {"magneto-api"}


# 21: the existing suite stays green (run by CI as `pytest -q tests/`); this file only adds tests.
