"""v0.80 — hourly energy buckets. Fail-on-main at 4ae9447; pass on feat branch."""
from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import datetime
from pathlib import Path

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.setdefault("MAGNETO_ENERGY_MAX_KW", "5")

from fastapi.testclient import TestClient
from zoneinfo import ZoneInfo

from app import energy_hours as eh
from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

_AUTH = {"Authorization": "Bearer ci-dummy-token-not-a-secret"}
LX = ZoneInfo("Europe/Lisbon")


@pytest.fixture(autouse=True)
def _reset(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    mc.reset_for_tests()
    et.reset_for_tests()
    eh.reset_for_tests()
    sp.reset_fingerprint()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    et.reset_for_tests()
    eh.reset_for_tests()
    et.set_wall_time_for_tests(None)


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c



def _epoch(y, m, d, hh=0, mm=0, ss=0) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=LX).timestamp()


def _prime_fine(t0: float, base_ongrid: int = 6_288_000) -> int:
    """Accept on-grid then off-grid absorb so later climbs are not swallowed."""
    et.set_wall_time_for_tests(lambda: t0)
    assert et.on_live_energy(float(base_ongrid), when=t0)
    t1 = t0 + 10
    et.set_wall_time_for_tests(lambda: t1)
    off = base_ongrid + 231
    assert et.on_live_energy(float(off), when=t1)
    assert et.fine_seen() is True
    return off


def test_version_is_0_80_0():
    assert app.version == "0.80.0"


def test_endpoint_exists_not_404(client):
    """At 4ae9447 this is 404; on v0.80 must not be 404 (auth/503 ok)."""
    r = client.get("/telemetry/mystique/energy/hours")
    assert r.status_code != 404
    r2 = client.get("/telemetry/mystique/energy/hours", headers=_AUTH)
    assert r2.status_code != 404


def test_unauthorized_401(client):
    r = client.get("/telemetry/mystique/energy/hours")
    assert r.status_code == 401


def test_dst_spring_23_hours():
    starts = eh.list_hour_starts("2026-03-29", LX)
    assert len(starts) == 23
    assert starts[0] == "2026-03-29T00:00:00+00:00"
    assert starts[1] == "2026-03-29T02:00:00+01:00"
    assert not any(s.startswith("2026-03-29T01:") for s in starts)


def test_dst_fall_25_hours():
    starts = eh.list_hour_starts("2026-10-25", LX)
    assert len(starts) == 25
    assert "2026-10-25T01:00:00+01:00" in starts
    assert "2026-10-25T01:00:00+00:00" in starts
    i1 = starts.index("2026-10-25T01:00:00+01:00")
    i2 = starts.index("2026-10-25T01:00:00+00:00")
    assert i1 < i2


def test_absorb_step_not_in_any_hour(client):
    t0 = _epoch(2026, 10, 10, 10, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", "6288000")
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", "6288231")  # +231 absorb
    assert et.fine_seen() is True
    body = eh.snapshot_hours(6288231.0)
    assert body is not None
    total_wh = sum(b["wh"] for b in body["today"]["buckets"])
    assert total_wh == 0
    assert body["today"]["total"] == 0.0


def test_coarse_hold_no_hour_advance(client):
    t0 = _epoch(2026, 10, 10, 10, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", "6288000")
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", "6288231")
    et.set_wall_time_for_tests(lambda: t0 + 70)
    mc.inject_live_for_tests("energy_wh", "6288331")  # +100 Wh
    before = eh.export_for_persist()
    wh_before = sum(
        b["wh"]
        for d in (before or {}).get("days", {}).values()
        for b in d.get("buckets", [])
    )
    et.set_wall_time_for_tests(lambda: t0 + 80)
    # coarse floor of 6288331 → 6288000
    ok = et.on_live_energy(6288000.0, when=t0 + 80)
    assert ok is True
    after = eh.export_for_persist()
    wh_after = sum(
        b["wh"]
        for d in (after or {}).get("days", {}).values()
        for b in d.get("buckets", [])
    )
    assert wh_after == wh_before


def test_confirm_hold_no_hour_advance_until_accept():
    t0 = _epoch(2026, 10, 10, 12, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    assert et.on_live_energy(1_000_000.0, when=t0)
    et.set_wall_time_for_tests(lambda: t0 + 60)
    assert et.on_live_energy(1_000_100.0, when=t0 + 60)
    wh1 = sum(b["wh"] for b in eh._days.get("2026-10-10", {}).values())
    # Huge impossible jump → pending hold
    et.set_wall_time_for_tests(lambda: t0 + 120)
    assert et.on_live_energy(1_500_000.0, when=t0 + 120) is False
    wh2 = sum(b["wh"] for b in eh._days.get("2026-10-10", {}).values())
    assert wh2 == wh1


def test_boundary_attributes_to_later_hour():
    # After fine_seen: 10:59:50 → 11:00:10, +50 Wh → all in 11:00 bucket
    t_prime = _epoch(2026, 10, 10, 10, 50, 0)
    off = _prime_fine(t_prime)
    t0 = _epoch(2026, 10, 10, 10, 59, 50)
    et.set_wall_time_for_tests(lambda: t0)
    assert et.on_live_energy(float(off + 10), when=t0)  # +10 in 10:00
    t1 = _epoch(2026, 10, 10, 11, 0, 10)
    et.set_wall_time_for_tests(lambda: t1)
    assert et.on_live_energy(float(off + 60), when=t1)  # +50 crosses into 11:00
    day = eh._days["2026-10-10"]
    h10 = day.get("2026-10-10T10:00:00+01:00", {}).get("wh", 0)
    h11 = day.get("2026-10-10T11:00:00+01:00", {}).get("wh", 0)
    assert h10 == 10
    assert h11 == 50


def test_rounding_total_from_wh_not_sum_of_kwh(client):
    t0 = _epoch(2026, 10, 10, 8, 0, 0)
    base = _prime_fine(t0, 3_000_000)
    # Three hours with 40 Wh each → 0.0 kWh each displayed, total 0.1
    for i, add in enumerate((40, 80, 120)):
        ti = t0 + 3600 * (i + 1)
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        assert et.on_live_energy(float(base + add), when=ti)
    body = eh.snapshot_hours(float(base + 120))
    assert body is not None
    buckets = body["today"]["buckets"]
    # Find buckets with our energy
    with_wh = [b for b in buckets if b["wh"] > 0]
    assert with_wh
    sum_kwh = sum(b["kwh"] for b in with_wh)
    assert body["today"]["total"] == pytest.approx(0.1)
    # Document: sum of displayed can differ
    assert abs(sum_kwh - body["today"]["total"]) <= 1.2


def test_restore_drops_garbage_hours(tmp_path, monkeypatch):
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    eh.import_from_persist(
        {
            "tz": "Europe/Lisbon",
            "meter_wh": "nope",
            "days": {"2026-10-10": {"buckets": [{"start": 1, "wh": float("nan")}]}},
        }
    )
    assert eh._days == {}
    assert eh._meter_wh is None

    eh.import_from_persist(
        {
            "tz": "Europe/Lisbon",
            "meter_wh": 100,
            "meter_t": 1_700_000_000.0,
            "days": {
                "2026-10-10": {
                    "buckets": [
                        {
                            "start": "2026-10-10T10:00:00+01:00",
                            "wh": 50,
                            "partial": False,
                        },
                        {"start": "bad", "wh": -5},
                        {"start": "2026-10-10T11:00:00+01:00", "wh": "x"},
                    ]
                }
            },
        }
    )
    assert "2026-10-10" in eh._days
    assert eh._days["2026-10-10"]["2026-10-10T10:00:00+01:00"]["wh"] == 50
    assert "2026-10-10T11:00:00+01:00" not in eh._days["2026-10-10"]


def test_persist_bounded_today_yesterday_only():
    t0 = _epoch(2026, 10, 8, 12, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    assert et.on_live_energy(1000.0, when=t0)
    t1 = _epoch(2026, 10, 9, 12, 0, 0)
    et.set_wall_time_for_tests(lambda: t1)
    assert et.on_live_energy(1100.0, when=t1)
    t2 = _epoch(2026, 10, 10, 12, 0, 0)
    et.set_wall_time_for_tests(lambda: t2)
    assert et.on_live_energy(1200.0, when=t2)
    exp = eh.export_for_persist()
    assert exp is not None
    days = set(exp["days"].keys())
    assert "2026-10-10" in days
    assert "2026-10-08" not in days  # pruned
    n = sum(len(d["buckets"]) for d in exp["days"].values())
    assert n <= eh.MAX_BUCKET_ENTRIES


def test_in_progress_vs_partial(client):
    """Current hour is in_progress; not partial merely for being current."""
    t_start = _epoch(2026, 10, 10, 13, 0, 5)
    base = _prime_fine(t_start, 5_000_000)
    t_mid = _epoch(2026, 10, 10, 13, 55, 0)
    et.set_wall_time_for_tests(lambda: t_mid)
    assert et.on_live_energy(float(base + 200), when=t_mid)
    t_cur = _epoch(2026, 10, 10, 14, 5, 0)  # 10 min gap < CARRY_OVER_S
    et.set_wall_time_for_tests(lambda: t_cur)
    assert et.on_live_energy(float(base + 300), when=t_cur)
    body = eh.snapshot_hours(float(base + 300))
    assert body is not None
    cur = [b for b in body["today"]["buckets"] if b["in_progress"]]
    assert len(cur) == 1
    assert cur[0]["start"] == "2026-10-10T14:00:00+01:00"
    # in_progress does not imply partial
    assert cur[0]["partial"] is False
    # older empty hours before first accept are partial
    early = body["today"]["buckets"][0]
    assert early["start"] == "2026-10-10T00:00:00+01:00"
    assert early["wh"] == 0
    assert early["partial"] is True
    assert early["in_progress"] is False


def test_hours_save_does_not_block_loop(monkeypatch, tmp_path):
    """v0.78 lesson: persist via to_thread; loop stall < 0.1 s."""
    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    mc.reset_for_tests()
    sp.reset_fingerprint()
    real = sp._atomic_write_sync

    def slow(path, text):
        time.sleep(0.3)
        real(path, text)

    monkeypatch.setattr(sp, "_atomic_write_sync", slow)

    async def main():
        lags = []
        stop = asyncio.Event()

        async def tick():
            last = time.monotonic()
            while not stop.is_set():
                await asyncio.sleep(0.02)
                now = time.monotonic()
                lags.append(now - last - 0.02)
                last = now

        # Populate hours in memory then save_state_now
        t0 = _epoch(2026, 10, 10, 10, 0, 0)
        et.set_wall_time_for_tests(lambda: t0)
        et.on_live_energy(4000_000.0, when=t0)
        ticker = asyncio.create_task(tick())
        await mc.save_state_now()
        await asyncio.sleep(0.05)
        stop.set()
        await ticker
        return lags

    lags = asyncio.run(main())
    assert state.exists()
    data = json.loads(state.read_text())
    assert "energy_hours" in data or "energy_day" in data
    assert lags
    assert max(lags) < 0.1, f"event loop blocked {max(lags):.3f}s"


def test_wh_exposed_alongside_kwh(client):
    t0 = _epoch(2026, 10, 10, 9, 0, 0)
    base = _prime_fine(t0, 7_000_000)
    et.set_wall_time_for_tests(lambda: t0 + 120)
    assert et.on_live_energy(float(base + 500), when=t0 + 120)
    body = eh.snapshot_hours(float(base + 500))
    assert body is not None
    hit = [b for b in body["today"]["buckets"] if b["wh"] == 500]
    assert hit
    assert hit[0]["kwh"] == 0.5
    assert "wh" in hit[0]


def test_current_hour_always_included():
    t0 = _epoch(2026, 10, 10, 16, 45, 0)
    base = _prime_fine(t0, 8_000_000)
    body = eh.snapshot_hours(float(base))
    assert body is not None
    starts = [b["start"] for b in body["today"]["buckets"]]
    assert "2026-10-10T16:00:00+01:00" in starts
    assert body["today"]["buckets"][-1]["in_progress"] is True
