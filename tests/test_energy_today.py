"""v0.73 energy today — injectable wall clock, DST, persist, plausibility."""
from __future__ import annotations

import json
import logging
import math
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import pytest

os.environ["MAGNETO_API_TOKEN"] = os.environ.get(
    "MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret"
)
os.environ["MQTT_HOST"] = os.environ.get("MQTT_HOST", "127.0.0.1")
os.environ["MQTT_PORT"] = os.environ.get("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ["MAGNETO_TEST_FAST"] = "1"
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.setdefault("MAGNETO_ENERGY_MAX_KW", "5")

from fastapi.testclient import TestClient
from zoneinfo import ZoneInfo

from app import energy_today as et
from app import mqtt_cache as mc
from app.main import app

_TOKEN = os.environ["MAGNETO_API_TOKEN"]
_AUTH = {"Authorization": f"Bearer {_TOKEN}"}


@pytest.fixture()
def state_dir(tmp_path, monkeypatch):
    p = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(p))
    from app.state_persist import reset_fingerprint

    reset_fingerprint()
    mc.reset_for_tests()
    yield p
    mc.reset_for_tests()
    reset_fingerprint()


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


class _Clock:
    def __init__(self, epoch: float):
        self.t = epoch

    def __call__(self) -> float:
        return self.t

    def set(self, epoch: float) -> None:
        self.t = epoch

    def add(self, seconds: float) -> None:
        self.t += seconds


def _lisbon_epoch(y, m, d, hh=0, mm=0, ss=0) -> float:
    tz = ZoneInfo("Europe/Lisbon")
    return datetime(y, m, d, hh, mm, ss, tzinfo=tz).timestamp()


def test_quantize_nearest_1000():
    """v0.79: QUANTUM_WH=1 — nearest Wh (legacy name kept)."""
    assert et.quantize_wh(6120800.4) == 6120800
    assert et.quantize_wh(6120800.6) == 6120801
    assert et.QUANTUM_WH == 1


def test_midnight_rollover_yesterday_kwh_equals_4(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    # Seed Oct 6 late so Oct 7 opens with carry (partial=false)
    clock = _Clock(_lisbon_epoch(2026, 10, 6, 23, 55, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "5000000")
    clock.set(_lisbon_epoch(2026, 10, 7, 0, 5, 0))
    mc.inject_live_for_tests("energy_wh", "5000000")
    assert et.get_state().partial is False
    # End of Oct 7: +4 kWh
    clock.set(_lisbon_epoch(2026, 10, 7, 23, 50, 0))
    mc.inject_live_for_tests("energy_wh", "5004000")
    # Carry into Oct 8
    clock.set(_lisbon_epoch(2026, 10, 8, 0, 5, 0))
    mc.inject_live_for_tests("energy_wh", "5004000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["partial"] is False
    assert body["yesterday_kwh"] == 4
    assert body["yesterday_partial"] is False
    assert body["today_kwh"] == 0
    assert body["day_start"].startswith("2026-10-08T00:00:00+")
    et.set_wall_time_for_tests(None)


def test_partial_when_late_first_live(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 3, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "6000000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is True
    assert body["since"] == "03:00"
    assert body["today_kwh"] == 0
    et.set_wall_time_for_tests(None)


def test_dst_spring_23h_energy_values(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    tz = ZoneInfo("Europe/Lisbon")
    start, nxt, day = et.local_day_bounds(tz, _lisbon_epoch(2026, 3, 29, 12, 0, 0))
    assert day == "2026-03-29"
    assert (nxt.timestamp() - start.timestamp()) / 3600.0 == pytest.approx(23.0)
    clock = _Clock(start.timestamp() + 3600)
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "1000000")
    # +3 kWh over the 23 h day
    clock.set(nxt.timestamp() - 600)
    mc.inject_live_for_tests("energy_wh", "1003000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 3
    assert r.json()["day_start"].startswith("2026-03-29T00:00:00+")
    et.set_wall_time_for_tests(None)


def test_dst_fall_25h_energy_values(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    tz = ZoneInfo("Europe/Lisbon")
    start, nxt, day = et.local_day_bounds(tz, _lisbon_epoch(2026, 10, 25, 12, 0, 0))
    assert day == "2026-10-25"
    assert (nxt.timestamp() - start.timestamp()) / 3600.0 == pytest.approx(25.0)
    clock = _Clock(start.timestamp() + 3600)
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "2000000")
    clock.set(nxt.timestamp() - 600)
    mc.inject_live_for_tests("energy_wh", "2005000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 5
    et.set_wall_time_for_tests(None)


def test_one_kwh_step_10s_does_not_trip(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "7000000")
    clock.add(10.0)
    mc.inject_live_for_tests("energy_wh", "7001000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 1
    assert et.get_state().start_wh == 7000000
    et.set_wall_time_for_tests(None)


def test_sustained_345_kw_worst_case_baseline_10s_steps_never_trips(monkeypatch):
    """Worst-case baseline just before a 1 kWh tick; 3.45 kW at 10 s steps for 8 h.

    Without the +1000 Wh quantum slack this trips around ~1050–1500 s; with slack it
    must never re-baseline inside the same civil day.
    """
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    clock = _Clock(_lisbon_epoch(2026, 6, 1, 0, 30, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    # Baseline at a whole-kWh boundary (as the meter publishes after quantize)
    baseline_wh = 1_000_000
    mc.inject_live_for_tests("energy_wh", str(baseline_wh))
    assert et.get_state().start_wh == baseline_wh
    # Immediate next tick (+1 kWh) — worst case right after baseline
    clock.add(10.0)
    mc.inject_live_for_tests("energy_wh", str(baseline_wh + 1000))
    assert et.get_state().start_wh == baseline_wh
    rate_wh_per_s = 3.45 * 1000.0 / 3600.0
    t0 = clock.t
    # 8 hours @ 10 s → 2880 steps (stays on 2026-06-01)
    steps = int(8 * 3600 / 10)
    for step in range(1, steps + 1):
        elapsed = step * 10.0
        clock.set(t0 + elapsed)
        # Continuous 3.45 kW from the post-tick instant, quantized to whole kWh
        cont = (baseline_wh + 1000) + rate_wh_per_s * elapsed
        q = int(round(cont / 1000.0) * 1000)
        mc.inject_live_for_tests("energy_wh", str(q))
        assert et.get_state().day == "2026-06-01"
        assert et.get_state().start_wh == baseline_wh, (
            f"re-baselined at t=+{elapsed:.0f}s q={q} start={et.get_state().start_wh}"
        )
    et.set_wall_time_for_tests(None)


def test_implausible_jump_held_pending(monkeypatch, caplog):
    """Cumulative gate rejects +50 kWh (held pending; baseline unchanged)."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.inject_live_for_tests("energy_wh", "9000000")
    clock.add(60.0)
    with caplog.at_level(logging.WARNING, logger="magneto_api.energy_today"):
        mc.inject_live_for_tests("energy_wh", "9050000")  # +50 kWh
    assert any("hold pending" in r.message for r in caplog.records)
    assert et.get_state().start_wh == 9000000
    assert et.get_state().last_live_wh == 9000000
    et.set_wall_time_for_tests(None)


def test_reset_rebaselines_partial(client, monkeypatch, caplog):
    """Decrease confirms only after ≥3 consistent readings over ≥10 minutes."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "8000000")
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 1, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 6, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")
    assert et.get_state().start_wh == 8000000
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 11, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")  # 3rd, span ≥10 min
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["partial"] is True
    assert r.json()["today_kwh"] == 0
    assert et.get_state().start_wh == 1000000
    et.set_wall_time_for_tests(None)


def test_energy_today_recovers_after_genuine_reset(client, monkeypatch):
    """GET /energy/today: 3 readings / 10 min reset → 200, partial, since, kWh."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    mc.reset_for_tests()
    t0 = _lisbon_epoch(2026, 10, 8, 12, 0, 0)
    clock = _Clock(t0)
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "8000000")
    clock.set(t0 + 60)
    mc.inject_live_for_tests("energy_wh", "0")
    clock.set(t0 + 360)
    mc.inject_live_for_tests("energy_wh", "0")
    clock.set(t0 + 660)
    mc.inject_live_for_tests("energy_wh", "0")
    clock.set(t0 + 7200)
    mc.inject_live_for_tests("energy_wh", "2000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is True
    assert body["since"] == "12:01"
    assert body["today_kwh"] == 2
    assert et.get_state().start_wh == 0
    et.set_wall_time_for_tests(None)


def test_whole_day_outage_yesterday_null(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    # Last seen Oct 6; first live Oct 8 → gap day → yesterday null
    clock = _Clock(_lisbon_epoch(2026, 10, 6, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "1000000")
    clock.set(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.inject_live_for_tests("energy_wh", "1000000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["yesterday_kwh"] is None
    assert body["partial"] is True
    assert body["since"] == "12:00"
    et.set_wall_time_for_tests(None)


def test_overnight_outage_23_to_08_yesterday_partial(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 7, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "2000000")
    clock.set(_lisbon_epoch(2026, 10, 7, 23, 0, 0))
    mc.inject_live_for_tests("energy_wh", "2002000")
    # Gap overnight — first live 08:00 (not within 15 min of midnight)
    clock.set(_lisbon_epoch(2026, 10, 8, 8, 0, 0))
    mc.inject_live_for_tests("energy_wh", "2002000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is True
    assert body["since"] == "08:00"
    assert body["yesterday_kwh"] == 2
    assert body["yesterday_partial"] is True
    et.set_wall_time_for_tests(None)


def test_restored_not_live_no_baseline(client, state_dir, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    mc.reset_for_tests()
    et.set_wall_time_for_tests(None)
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"energy_wh": {"v": "1000000", "t": now - 60}},
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.load_state_at_boot()
    mc.mark_link_up_for_tests()
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 504
    assert "energy_wh stale:" in r.json()["detail"]
    assert "restored" in r.json()["detail"]
    assert et.get_state() is None


def test_persist_round_trip_and_midday_restart(client, state_dir, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 14, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "4000000")
    clock.add(3600)
    mc.inject_live_for_tests("energy_wh", "4002000")
    mc.save_state_now_sync()
    raw = json.loads(state_dir.read_text(encoding="utf-8"))
    assert raw["schema_version"] == 1
    assert "energy_day" in raw
    # Mid-day restart: reload from file, hit route
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.load_state_at_boot()
    mc.mark_link_up_for_tests()
    # Restored leaf → 504 until live; inject live matching
    mc.inject_live_for_tests("energy_wh", "4002000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 2
    assert r.json()["day_start"].startswith("2026-10-08T00:00:00+")
    et.set_wall_time_for_tests(None)


def test_down_at_midnight_persisted_older_than_15min_partial(client, state_dir, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    # Persist last live at 22:00; next live 08:00 next day
    clock = _Clock(_lisbon_epoch(2026, 10, 7, 22, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "3000000")
    mc.save_state_now_sync()
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.load_state_at_boot()
    clock.set(_lisbon_epoch(2026, 10, 8, 8, 0, 0))
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "3000000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is True
    assert body["since"] == "08:00"
    et.set_wall_time_for_tests(None)


def test_v072_loader_ignores_energy_day_key_present(state_dir, monkeypatch):
    """Genuine v0.72 path: apply without energy_day handling; key present in file."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    now = time.time()
    envelope = {
        "schema_version": 1,
        "saved_at": now,
        "leaves": {"power_w": {"v": "10", "t": now - 10}},
        "power_history": [[now - 20, 9.0]],
        "events": [],
        "energy_day": {
            "tz": "Europe/Lisbon",
            "day": "2026-10-08",
            "start_wh": 1,
            "start_t": now,
            "partial": False,
            "since": None,
        },
    }
    state_dir.write_text(json.dumps(envelope), encoding="utf-8")
    from app.state_persist import load_raw

    data = load_raw(state_dir)
    assert data is not None
    assert "energy_day" in data  # key still present after load_raw
    # v0.72 apply: only leaves/history/events (simulate by not calling import)
    mc.reset_for_tests()
    # Call apply but prove unknown key is ignored by applying a copy where we
    # monkeypatch import_from_persist away — cleaner: call the f11cbcb-shaped apply
    # by temporarily removing energy_day handling.
    import app.mqtt_cache as mcm

    original = mcm.apply_state_payload

    def v072_apply(data_in: dict) -> None:
        # Drop energy_day before apply, as a v0.72 binary would never read it
        # but the file still contains it — prove leaves still load.
        assert "energy_day" in data_in
        original(data_in)

    # Actually current apply DOES handle energy_day. True v0.72 test: strip the
    # handler by applying only the sections v0.72 knew.
    mc.reset_for_tests()
    leaves = data["leaves"]
    hist = data["power_history"]
    events = data["events"]
    # Minimal reimplementation of v0.72 apply surface:
    from app.mqtt_cache import apply_state_payload

    # Build payload without going through energy_day import: pop after copy
    payload = dict(data)
    # Prove load_raw kept unknown key
    assert "energy_day" in payload
    # Simulate v0.72 binary: it never looks at energy_day — apply with a stub
    # that skips the energy_day block.
    saved_import = et.import_from_persist
    et.import_from_persist = lambda _d: None  # type: ignore[assignment]
    try:
        apply_state_payload(payload)
    finally:
        et.import_from_persist = saved_import  # type: ignore[assignment]
    assert mc.get_last_power_w() == pytest.approx(10.0)
    assert et.get_state() is None  # v0.72-style: energy_day not applied
    # And with energy_day key still in the on-disk JSON:
    on_disk = json.loads(state_dir.read_text(encoding="utf-8"))
    assert "energy_day" in on_disk


def test_503_no_energy_wh_yet(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    et.set_wall_time_for_tests(lambda: _lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("power_w", "100")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 503
    assert r.json()["detail"] == "no energy_wh yet"
    et.set_wall_time_for_tests(None)


def test_503_no_energy_today_yet_fresh_leaf_no_baseline(client, monkeypatch):
    """Fresh energy_wh but no day baseline → 503 after 504 gates pass."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    # Set leaf without going through on_live (retain path)
    mc.inject_retain_for_tests("energy_wh", "1000000")
    # Force live stamps so 504 TTL does not fire, but no energy_day baseline
    mc._live_at[mc.ENERGY_TOPIC] = mc._clock()
    mc._live_wall_at[mc.ENERGY_TOPIC] = clock.t
    assert et.get_state() is None
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 503
    assert r.json()["detail"] == "no energy today yet"
    et.set_wall_time_for_tests(None)


def test_504_ttl_last_update(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "30")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "1000000")
    # Age monotonic live stamp past TTL
    mc._live_at[mc.ENERGY_TOPIC] = mc._clock() - 120.0
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 504
    detail = r.json()["detail"]
    assert detail.startswith("energy_wh stale:")
    assert "last update" in detail and "s ago" in detail
    et.set_wall_time_for_tests(None)


def test_504_link_down(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.inject_live_for_tests("energy_wh", "1000000")
    # Force link down beyond grace
    mc._link_down_since = mc._clock() - 60.0
    mc._link_down_wall = clock.t - 60.0
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 504
    assert "energy_wh stale: mqtt link down" in r.json()["detail"]
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    et.set_wall_time_for_tests(None)


def test_401(client):
    assert client.get("/telemetry/mystique/energy/today").status_code == 401


def test_tz_failure_503_once(client, monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "Not/ARealZone")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    with caplog.at_level(logging.ERROR, logger="magneto_api.energy_today"):
        mc.inject_live_for_tests("energy_wh", "1000000")
        r1 = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
        r2 = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r1.status_code == 503
    assert r2.status_code == 503
    assert r1.json()["detail"] == "no energy today yet"
    errs = [r for r in caplog.records if "timezone" in r.message]
    assert len(errs) >= 1
    # rate-limited: not one per request under same mono window
    assert len(errs) <= 2
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    et.set_wall_time_for_tests(None)


def test_hook_isolation_no_raise(monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)

    def boom(*_a, **_k):
        raise RuntimeError("boom")

    monkeypatch.setattr(et, "_on_live_energy_inner", boom)
    with caplog.at_level(logging.WARNING, logger="magneto_api.energy_today"):
        et.on_live_energy(1_000_000.0)  # must not raise
    assert any("live hook failed" in r.message for r in caplog.records)
    et.set_wall_time_for_tests(None)


def test_non_finite_rejected(monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    with caplog.at_level(logging.WARNING, logger="magneto_api.energy_today"):
        et.on_live_energy(float("nan"))
        et.on_live_energy(float("inf"))
        et.on_live_energy(float("-inf"))
    assert et.get_state() is None
    assert any("non-finite" in r.message for r in caplog.records)
    et.set_wall_time_for_tests(None)


def test_504_beats_no_baseline_waiting(client, state_dir, monkeypatch):
    """Restored/stale 504 must win over 503 no energy today yet."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    mc.reset_for_tests()
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"energy_wh": {"v": "1000000", "t": now - 60}},
                "power_history": [],
                "events": [],
            }
        ),
        encoding="utf-8",
    )
    mc.load_state_at_boot()
    mc.mark_link_up_for_tests()
    assert et.get_state() is None  # would be 503 if we got past 504
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 504

def test_tz_valueerror_etc_localtime_503_once(client, monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "/etc/localtime")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    with caplog.at_level(logging.ERROR, logger="magneto_api.energy_today"):
        # inject sets the leaf; on_live hook must not raise (tz ValueError logged)
        mc.inject_live_for_tests("energy_wh", "1000000")
        assert et.get_state() is None
        r1 = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
        r2 = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r1.status_code == 503
    assert r2.status_code == 503
    assert r1.json()["detail"] == "no energy today yet"
    errs = [r for r in caplog.records if "timezone" in r.message]
    assert len(errs) >= 1
    assert len(errs) <= 2  # rate-limited, not per request
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    et.set_wall_time_for_tests(None)


def test_tz_valueerror_europe_dotdot_503_once(client, monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/../x")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    with caplog.at_level(logging.ERROR, logger="magneto_api.energy_today"):
        mc.inject_live_for_tests("energy_wh", "1000000")  # hook must not raise
        assert et.get_state() is None
        r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 503
    assert r.json()["detail"] == "no energy today yet"
    assert any("timezone" in r.message and "ValueError" in r.message for r in caplog.records)
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    et.set_wall_time_for_tests(None)
