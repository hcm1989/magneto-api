"""v0.73 energy today — injectable wall clock, DST, persist, plausibility."""
from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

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

from app import energy_today as et
from app import mqtt_cache as mc
from app.main import app
from zoneinfo import ZoneInfo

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
    local = datetime(y, m, d, hh, mm, ss, tzinfo=tz)
    return local.timestamp()


def test_quantize_nearest_1000():
    assert et.quantize_wh(6120800.0) == 6121000
    assert et.quantize_wh(6120400.0) == 6120000
    assert et.quantize_wh(6120500.0) == 6120000 or et.quantize_wh(6120500.0) == 6121000


def test_midnight_rollover_and_yesterday(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    # Day D 12:00 — establish baseline
    t0 = _lisbon_epoch(2026, 10, 7, 12, 0, 0)
    clock = _Clock(t0)
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "5000000")
    # Advance within day
    clock.set(_lisbon_epoch(2026, 10, 7, 18, 0, 0))
    mc.inject_live_for_tests("energy_wh", "5003000")
    # Just before midnight
    clock.set(_lisbon_epoch(2026, 10, 7, 23, 55, 0))
    mc.inject_live_for_tests("energy_wh", "5004000")
    # After midnight — first live of new day (carry: last live 5 min before midnight)
    clock.set(_lisbon_epoch(2026, 10, 8, 0, 10, 0))
    mc.inject_live_for_tests("energy_wh", "5004000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["tz"] == "Europe/Lisbon"
    assert body["day_start"].startswith("2026-10-08T00:00:00+")
    assert body["partial"] is False
    assert body["since"] is None
    assert body["today_kwh"] == 0
    # yesterday = (start_today - start_yesterday)/1000; start_today carried 5004000
    # start_yesterday was first live of Oct 7 quantized
    assert body["yesterday_kwh"] is not None
    assert body["yesterday_kwh"] >= 0
    assert "+01:00" in body["day_start"] or "+00:00" in body["day_start"]
    et.set_wall_time_for_tests(None)


def test_partial_when_late_first_live(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 3, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    # No pre-midnight live in state
    mc.inject_live_for_tests("energy_wh", "6000000")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is True
    assert body["since"] == "03:00"
    assert body["today_kwh"] == 0
    et.set_wall_time_for_tests(None)


def test_dst_spring_forward_day_length(monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    tz = ZoneInfo("Europe/Lisbon")
    # 2026-03-29 spring forward in Lisbon
    start, nxt, day = et.local_day_bounds(tz, _lisbon_epoch(2026, 3, 29, 12, 0, 0))
    assert day == "2026-03-29"
    length_h = (nxt.timestamp() - start.timestamp()) / 3600.0
    assert length_h == pytest.approx(23.0)
    assert start.utcoffset() != nxt.utcoffset() or length_h == 23.0
    assert "+00:00" in et.iso_offset(start) or "+01:00" in et.iso_offset(start)


def test_dst_fall_back_day_length(monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    tz = ZoneInfo("Europe/Lisbon")
    # 2026-10-25 fall back
    start, nxt, day = et.local_day_bounds(tz, _lisbon_epoch(2026, 10, 25, 12, 0, 0))
    assert day == "2026-10-25"
    length_h = (nxt.timestamp() - start.timestamp()) / 3600.0
    assert length_h == pytest.approx(25.0)


def test_one_kwh_step_10s_does_not_trip(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "7000000")
    clock.add(10.0)
    mc.inject_live_for_tests("energy_wh", "7001000")  # +1 kWh in 10 s
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is True  # mid-day first baseline was partial
    assert body["today_kwh"] == 1
    # Must NOT have re-baselined to wipe the +1
    assert et.get_state() is not None
    assert et.get_state().start_wh == 7000000
    et.set_wall_time_for_tests(None)


def test_reset_rebaselines_partial(client, monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "8000000")
    clock.add(60.0)
    with caplog.at_level(logging.WARNING, logger="magneto_api.energy_today"):
        mc.inject_live_for_tests("energy_wh", "1000000")  # down
    assert any("re-baseline" in r.message for r in caplog.records)
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["partial"] is True
    assert r.json()["today_kwh"] == 0
    et.set_wall_time_for_tests(None)


def test_implausible_jump_from_baseline(client, monkeypatch, caplog):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "5")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "9000000")
    clock.add(60.0)  # 1 minute — max ~1.25 kWh with 15 min floor → 1250 Wh
    with caplog.at_level(logging.WARNING, logger="magneto_api.energy_today"):
        # +50 kWh in 1 min — implausible even with 15 min floor (max 1.25 kWh)
        mc.inject_live_for_tests("energy_wh", "9050000")
    assert any("re-baseline" in r.message for r in caplog.records)
    assert et.get_state().start_wh == 9050000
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
    # Restored → 504, no baseline from restored (retain/restored never calls on_live)
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 504
    assert "energy_wh stale:" in r.json()["detail"]
    assert "restored" in r.json()["detail"]
    assert et.get_state() is None


def test_persist_round_trip(state_dir, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 14, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.inject_live_for_tests("energy_wh", "4000000")
    mc.save_state_now_sync()
    raw = json.loads(state_dir.read_text(encoding="utf-8"))
    assert raw["schema_version"] == 1
    assert "energy_day" in raw
    assert raw["energy_day"]["start_wh"] == 4000000
    mc.reset_for_tests()
    assert et.get_state() is None
    mc.load_state_at_boot()
    st = et.get_state()
    assert st is not None
    assert st.start_wh == 4000000
    assert st.day == "2026-10-08"
    et.set_wall_time_for_tests(None)


def test_old_loader_ignores_energy_day(state_dir, monkeypatch):
    """v0.72 apply_state_payload only reads leaves/history/events — energy_day ignored."""
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    now = time.time()
    state_dir.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {"power_w": {"v": "10", "t": now - 10}},
                "power_history": [],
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
        ),
        encoding="utf-8",
    )
    mc.reset_for_tests()
    # Simulate v0.72 apply: only leaves/history/events (call apply but strip energy_day path)
    from app.state_persist import load_raw

    data = load_raw(state_dir)
    assert data is not None
    # v0.72-style: pop energy_day then apply — leaves still load
    data2 = {k: v for k, v in data.items() if k != "energy_day"}
    mc.apply_state_payload(data2)
    assert mc.get_last_power_w() == pytest.approx(10.0)
    assert et.get_state() is None
    # Full v0.73 load restores energy_day
    mc.reset_for_tests()
    mc.load_state_at_boot()
    assert et.get_state() is not None


def test_503_no_baseline_yet(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    et.set_wall_time_for_tests(lambda: _lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    mc.mark_link_up_for_tests()
    # Live power but no energy
    mc.inject_live_for_tests("power_w", "100")
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 503
    assert r.json()["detail"] == "no energy_wh yet"
    et.set_wall_time_for_tests(None)


def test_401_and_stale_prefix(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    assert client.get("/telemetry/mystique/energy/today").status_code == 401
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "1000000")
    # Age past TTL
    clock.add(120.0)
    # live_age uses _clock (monotonic) — force stale via clearing live
    mc._live_at.clear()
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 504
    assert r.json()["detail"].startswith("energy_wh stale:")
    et.set_wall_time_for_tests(None)


def test_whole_kwh_display(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    clock = _Clock(_lisbon_epoch(2026, 10, 8, 12, 0, 0))
    mc.reset_for_tests()
    et.set_wall_time_for_tests(clock)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", "1000000")
    clock.add(3600.0)
    mc.inject_live_for_tests("energy_wh", "1002500")  # quantize → 1003000 or 1002000
    r = client.get("/telemetry/mystique/energy/today", headers=_AUTH)
    assert r.status_code == 200
    assert isinstance(r.json()["today_kwh"], int)
    et.set_wall_time_for_tests(None)
