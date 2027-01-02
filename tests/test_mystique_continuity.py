"""v1.58 — GET /telemetry/mystique/power/continuity (paper r3 §7.1, T1–T11).

T1, T2, T5, T7–T11 fail on base 5ba16392 (no route, version 0.114.0, no module).
T3, T4, T6 are guards and pass on both. In-process only; dummy bearer; no network.
"""
from __future__ import annotations

from pathlib import Path

import ast
import os
import time

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from fastapi.testclient import TestClient

from app import mqtt_cache as mc
from app.main import app

TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/power/continuity"
SOURCE = "magneto-api live receive of power_w"
TOPIC = "qe/asteroid-m/mystique/power_w"


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


@pytest.fixture(autouse=True)
def _reset():
    mc.reset_for_tests()
    yield
    mc.reset_for_tests()


def _samples(times: list[float], watts: float = 100.0) -> list[tuple[float, float]]:
    return [(t, watts) for t in times]


def _assert_partition(body: dict) -> None:
    w = body["window"]
    parts = w["online_s"] + w["gap_s"] + w["api_gap_s"]
    assert abs(w["covered_s"] - parts) < 1e-6
    assert abs(w["covered_s"] - (body["as_of_t"] - w["coverage_start"])) < 1e-6
    assert abs(parts - (body["as_of_t"] - w["coverage_start"])) < 1e-6


def _build(mod, samples, events, **kw):
    defaults = dict(
        gap_threshold_s=12.0,
        boot_mono=0.0,
        now_mono=1.0,
        link_down_for_s=None,
        grace_s=15.0,
        tz=None,
    )
    defaults.update(kw)
    return mod.build_continuity(samples, events, **defaults)


def _gaps(mod, samples, events, **kw):
    defaults = dict(
        gap_threshold_s=12.0,
        boot_mono=0.0,
        now_mono=1.0,
        link_down_for_s=None,
        grace_s=15.0,
        tz=None,
    )
    defaults.update(kw)
    return mod.continuity_gaps(samples, events, **defaults)


# --- T1 route exists (404 on base; 200 or 503 on head) ------------------------------------
def test_t1_get_continuity(client):
    r = client.get(PATH, headers=H)
    if r.status_code == 200:
        body = r.json()
        assert body["schema_version"] == 1
        assert body["source"] == SOURCE
    else:
        assert r.status_code == 503, r.status_code
        assert r.json()["detail"] == "no power_w history yet"
    assert client.get(PATH).status_code == 401
    assert client.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"}).status_code == 401
    assert client.get(PATH + "?window_s=59", headers=H).status_code == 422
    assert client.get(PATH + "?window_s=3601", headers=H).status_code == 422
    assert client.post(PATH, headers=H).status_code == 405


# --- T2 served version ----------------------------------------------------------------------
def test_t2_version():
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")


# --- T3 / T4 / T6 guards (pass on base and head) --------------------------------------------
def test_t3_power_history_not_404(client):
    r = client.get("/telemetry/mystique/power/history", headers=H)
    assert r.status_code != 404


def test_t4_sabretooth_link_health(client):
    r = client.get("/telemetry/sabretooth/link-health", headers=H)
    assert r.status_code == 200
    assert r.json()["schema_version"] == 1


def test_t6_no_mystique_status_topic():
    assert not any("mystique/status" in t for t in mc.TOPICS)


# --- T5 import + pure units + route uses the builder ---------------------------------------
def test_t5_import_and_pure_units(client, monkeypatch):
    import app.mystique_continuity as mod

    src = open(mod.__file__, encoding="utf-8").read()
    assert "\r" not in src
    tree = ast.parse(src)
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module != "__future__":
            imported.append((node.module or "").split(".")[0])
    assert set(imported) <= {"datetime", "statistics"}
    assert "15 s" in src and "grace" in src  # N1 docstring

    assert mod.build_continuity([], [], as_of_t=1000.0, window_s=60) is None
    assert mod.build_continuity([(100.0, 1.0)], [], as_of_t=1000.0, window_s=60) is None

    times = [940.0 + 2 * i for i in range(31)]  # 940..1000 inclusive, 2 s
    body = _build(mod, _samples(times), [], as_of_t=1000.0, window_s=60, boot_t=0.0, ring_len=len(times))
    assert body["schema_version"] == 1
    assert body["source"] == SOURCE
    assert body["topic"] == TOPIC
    assert set(body) == {
        "schema_version", "source", "topic", "as_of", "as_of_t", "gap_threshold_s",
        "counter", "api_mqtt", "window", "ring",
    }
    w = body["window"]
    assert w["disconnects"] == 0 and w["api_gaps"] == 0 and w["api_gap_s"] == 0.0
    assert w["online_s"] == 60.0 and w["gap_s"] == 0.0 and w["covered_s"] == 60.0
    assert w["complete"] is True and w["sessions"]["open"] == 1
    assert body["counter"]["memory_only"] is True and body["counter"]["reset_on_restart"] is True
    assert body["api_mqtt"]["link"] == "up" and body["api_mqtt"]["grace_s"] == 15.0
    assert body["ring"] == {"cap": 1800, "kept": len(times), "history_window_s": 3600, "truncated": False}
    _assert_partition(body)

    # Route returns the same builder result (read-only snapshot; no publish).
    wall, mono = 1_700_000_000.0, 50_000.0
    monkeypatch.setattr(time, "time", lambda: wall)
    monkeypatch.setattr(mc, "_clock", lambda: mono)
    mc.reset_for_tests()
    mc._boot_t = wall - 10_000.0
    mc._boot_mono = mono - 10_000.0
    mc.mark_link_up_for_tests()
    mc._events.clear()
    mc._power_history.extend([(wall - 4.0, 10.0), (wall - 2.0, 11.0), (wall, 12.0)])
    before = len(mc._power_history)
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    got = r.json()
    assert len(mc._power_history) == before  # snapshot does not prune or append
    assert got["schema_version"] == 1 and got["source"] == SOURCE and got["topic"] == TOPIC
    assert got["window"]["disconnects"] == 0 and got["window"]["api_gaps"] == 0
    assert got["window"]["online_s"] == 4.0 and got["window"]["gap_s"] == 56.0
    assert got["window"]["sessions"]["open"] == 1
    assert got["gap_threshold_s"] == 12.0
    _assert_partition(got)
    # Samples older than the window: same 503 detail as /power/history.
    mc._power_history.clear()
    mc._power_history.append((wall - 120.0, 10.0))
    r = client.get(PATH + "?window_s=60", headers=H)
    hist = client.get("/telemetry/mystique/power/history", headers=H)
    assert r.status_code == 503 and r.json()["detail"] == "no power_w history yet"
    assert hist.status_code == 200  # still inside the 3600 s history window


# --- T7 restored ring + restart hole containing boot_t -------------------------------------
def test_t7_restored_ring_restart_hole_is_api_gap():
    import app.mystique_continuity as mod

    as_of, boot = 10_000.0, 9_500.0
    samples = _samples([9400.0, 9410.0, 9520.0, 9530.0])
    body = _build(mod, samples, [], as_of_t=as_of, window_s=3600, boot_t=boot, ring_len=4)
    w = body["window"]
    assert w["disconnects"] == 0 and w["api_gaps"] == 1
    assert w["api_gap_s"] == 110.0  # 9410→9520 contains boot_t
    assert w["sessions"]["complete"] == 0  # an api_gap does not close a session
    _assert_partition(body)
    gaps = _gaps(mod, samples, [], as_of_t=as_of, window_s=3600, boot_t=boot, ring_len=4)
    hole = [g for g in gaps if g["t0"] == 9410.0 and g["t1"] == 9520.0]
    assert hole == [{"t0": 9410.0, "t1": 9520.0, "kind": "api_gap", "dur_s": 110.0}]
    assert all(g["kind"] != "disconnect" for g in gaps)


# --- T8 receive gap overlapping an API mqtt down ------------------------------------------
def test_t8_gap_overlapping_link_down_is_api_gap():
    import app.mystique_continuity as mod

    as_of = 500.0
    samples = _samples([110.0, 120.0, 300.0, 310.0])
    events = [
        {"key": "mqtt", "state": "down", "t": 150.0},
        {"key": "mqtt", "state": "up", "t": 250.0, "dur_s": 100},
    ]
    body = _build(mod, samples, events, as_of_t=as_of, window_s=400, boot_t=1.0, ring_len=4)
    w = body["window"]
    assert w["api_gaps"] == 1 and w["disconnects"] == 0
    assert w["api_gap_s"] == 180.0  # 120→300 overlaps mqtt down [150, 250]
    _assert_partition(body)
    gaps = _gaps(mod, samples, events, as_of_t=as_of, window_s=400, boot_t=1.0, ring_len=4)
    mid = [g for g in gaps if g["t0"] == 120.0 and g["t1"] == 300.0]
    assert mid and mid[0]["kind"] == "api_gap"
    assert not any(g["kind"] == "disconnect" for g in gaps)


# --- T9 truncated ring: 1800 samples @ 1 s inside a 3600 s window --------------------------
def test_t9_truncated_ring_no_leading_gap():
    import app.mystique_continuity as mod

    as_of = 10_000.0
    times = [as_of - 1799 + i for i in range(1800)]
    body = _build(
        mod, _samples(times), [], as_of_t=as_of, window_s=3600, boot_t=0.0, ring_len=1800,
    )
    w = body["window"]
    assert body["ring"]["truncated"] is True
    assert body["ring"]["kept"] == 1800 and body["ring"]["cap"] == 1800
    assert w["complete"] is False
    assert w["covered_s"] == 1799.0  # 1800 samples @ 1 s; paper ≈1800
    assert w["gap_s"] == 0.0 and w["api_gap_s"] == 0.0 and w["online_s"] == 1799.0
    assert w["disconnects"] == 0 and w["api_gaps"] == 0
    assert w["coverage_start"] == times[0]
    assert w["samples"] == 1800
    assert w["sessions"]["open"] == 1
    _assert_partition(body)
    gaps = _gaps(mod, _samples(times), [], as_of_t=as_of, window_s=3600, boot_t=0.0, ring_len=1800)
    assert gaps == []  # no leading hole when the ring itself is the coverage start


# --- T10 G1: unmatched down before boot closes at boot; post-boot 30 s gap is a disconnect --
def test_t10_stale_unmatched_down_closes_at_boot():
    import app.mystique_continuity as mod

    boot, as_of = 1000.0, 1062.0
    window_s = 262  # coverage_start = 800; leading hole 800→1010 spans boot_t
    times = [1010.0, 1020.0, 1050.0, 1060.0]
    events = [{"key": "mqtt", "state": "down", "t": 500.0}]  # unmatched, t < boot, link up
    kw = dict(as_of_t=as_of, window_s=window_s, boot_t=boot, ring_len=4, link_down_for_s=None)
    body = _build(mod, _samples(times), events, **kw)
    w = body["window"]
    # Totals: leading api_gap 210 s, one 30 s disconnect, 22 s online (10+10+tail 2). Tail is online.
    assert w["online_s"] == 22.0
    assert w["gap_s"] == 30.0
    assert w["api_gap_s"] == 210.0
    assert w["api_gaps"] == 1 and w["disconnects"] == 1
    assert w["covered_s"] == 262.0
    assert w["sessions"]["open"] == 1 and w["sessions"]["complete"] == 1
    _assert_partition(body)
    gaps = _gaps(mod, _samples(times), events, **kw)
    by_span = {(g["t0"], g["t1"]): g["kind"] for g in gaps}
    assert by_span[(800.0, 1010.0)] == "api_gap"  # gap spanning boot_t
    assert by_span[(1020.0, 1050.0)] == "disconnect"  # post-boot 30 s gap
    assert not any(g["t0"] < 1050.0 and g["t1"] > 1020.0 and g["kind"] == "api_gap" for g in gaps)
    # G1: the stale down must not stay open past boot (that would swallow the 30 s gap).
    assert mod.mqtt_down_intervals(events, boot_t=boot, as_of_t=as_of, api_link_down=False) == [(500.0, 1000.0)]


# --- T11 G2: up-only row rebuilds [t_up - dur_s, t_up] and that overlap is an api_gap ------
def test_t11_up_only_dur_s_rebuilds_api_gap():
    import app.mystique_continuity as mod

    as_of, boot = 500.0, 1.0
    samples = _samples([110.0, 120.0, 300.0, 310.0])
    events = [{"key": "mqtt", "state": "up", "t": 250.0, "dur_s": 60}]
    assert mod.mqtt_down_intervals(events, boot_t=boot, as_of_t=as_of, api_link_down=False) == [(190.0, 250.0)]
    body = _build(mod, samples, events, as_of_t=as_of, window_s=400, boot_t=boot, ring_len=4)
    w = body["window"]
    assert w["api_gaps"] == 1 and w["disconnects"] == 0
    assert w["api_gap_s"] == 180.0
    _assert_partition(body)
    gaps = _gaps(mod, samples, events, as_of_t=as_of, window_s=400, boot_t=boot, ring_len=4)
    mid = [g for g in gaps if g["t0"] == 120.0 and g["t1"] == 300.0]
    assert mid and mid[0]["kind"] == "api_gap"
    assert not any(g["kind"] == "disconnect" for g in gaps)
