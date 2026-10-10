"""v0.80 — hourly energy buckets. Fail-on-main at 4ae9447; pass on feat branch.

E2E tests use only TestClient + mqtt inject + GET /energy/hours (no energy_hours
import required for collection). Unit/helper tests lazy-import energy_hours and
ERROR with ImportError on a true 4ae9447 tree that lacks the module.
"""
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

from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

_AUTH = {"Authorization": "Bearer ci-dummy-token-not-a-secret"}
LX = ZoneInfo("Europe/Lisbon")


def _eh():
    """Lazy import — ImportError on true 4ae9447 (no app.energy_hours)."""
    from app import energy_hours as eh

    return eh


@pytest.fixture(autouse=True)
def _reset(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _eh().reset_for_tests()
    except ImportError:
        pass
    sp.reset_fingerprint()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _eh().reset_for_tests()
    except ImportError:
        pass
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


def _inject_prime(t0: float, base_ongrid: int = 6_288_000) -> int:
    """Prime via real ingest path (inject_live_for_tests)."""
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", str(base_ongrid))
    t1 = t0 + 10
    et.set_wall_time_for_tests(lambda: t1)
    off = base_ongrid + 231
    mc.inject_live_for_tests("energy_wh", str(off))
    assert et.fine_seen() is True
    return off


def _get_hours(client):
    return client.get("/telemetry/mystique/energy/hours", headers=_AUTH)


# --- E2E / route (collect on 4ae9447; fail for behavioural reasons) ---


def test_version_is_0_80_0():
    assert app.version == "0.80.0"


def test_endpoint_exists_not_404(client):
    """At 4ae9447 this is 404; on v0.80 must not be 404 (auth/503 ok)."""
    r = client.get("/telemetry/mystique/energy/hours")
    assert r.status_code != 404
    r2 = _get_hours(client)
    assert r2.status_code != 404


def test_unauthorized_401(client):
    r = client.get("/telemetry/mystique/energy/hours")
    assert r.status_code == 401


def test_e2e_dst_spring_23_buckets_via_endpoint(client):
    """Endpoint must expose 23 Lisbon hours on 2026-03-29 (fail 404 on main)."""
    t0 = _epoch(2026, 3, 29, 12, 0, 0)
    off = _inject_prime(t0)
    et.set_wall_time_for_tests(lambda: t0 + 120)
    mc.inject_live_for_tests("energy_wh", str(off + 50))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["today"]["day"] == "2026-03-29"
    starts = [b["start"] for b in body["today"]["buckets"]]
    # through current hour (12:00) — spring day has no 01:00
    assert "2026-03-29T01:00:00+00:00" not in starts
    assert "2026-03-29T01:00:00+01:00" not in starts
    assert starts[0] == "2026-03-29T00:00:00+00:00"
    assert "2026-03-29T02:00:00+01:00" in starts
    # Full-day enum checked via helper; e2e: count through noon = 12 buckets
    # (00,02,03,...,12) = 1 + 11 = 12 on spring-forward day
    assert len(starts) == 12
    assert body["today"]["buckets"][-1]["in_progress"] is True


def test_e2e_dst_fall_25_day_keys_via_endpoint(client):
    """Endpoint must include both fold 01:00 offsets when serving 2026-10-25."""
    t0 = _epoch(2026, 10, 25, 3, 30, 0)  # after both 01:00 folds
    off = _inject_prime(t0, 7_000_000)
    et.set_wall_time_for_tests(lambda: t0 + 60)
    mc.inject_live_for_tests("energy_wh", str(off + 40))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["today"]["day"] == "2026-10-25"
    starts = [b["start"] for b in body["today"]["buckets"]]
    assert "2026-10-25T01:00:00+01:00" in starts
    assert "2026-10-25T01:00:00+00:00" in starts
    # through 03:00 inclusive on fall-back day: 00,01+01,01+00,02,03 = 5
    assert len(starts) == 5
    assert starts.index("2026-10-25T01:00:00+01:00") < starts.index(
        "2026-10-25T01:00:00+00:00"
    )


def test_e2e_rounding_total_via_endpoint(client):
    """GET /hours total from Wh; sum of displayed kwh may differ (fail 404 on main)."""
    t0 = _epoch(2026, 10, 10, 8, 0, 0)
    off = _inject_prime(t0, 3_000_000)
    for i, add in enumerate((40, 80, 120)):
        ti = t0 + 3600 * (i + 1)
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        mc.inject_live_for_tests("energy_wh", str(off + add))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["today"]["total"] == pytest.approx(0.1)
    with_wh = [b for b in body["today"]["buckets"] if b["wh"] > 0]
    assert with_wh
    assert all("wh" in b and "kwh" in b for b in with_wh)
    sum_kwh = sum(b["kwh"] for b in with_wh)
    assert abs(sum_kwh - body["today"]["total"]) <= 1.2


def test_e2e_absorb_not_in_hours_via_endpoint(client):
    t0 = _epoch(2026, 10, 10, 10, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", "6288000")
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", "6288231")
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    body = r.json()
    assert sum(b["wh"] for b in body["today"]["buckets"]) == 0
    assert body["today"]["total"] == 0.0


def test_e2e_boundary_later_hour_via_endpoint(client):
    t_prime = _epoch(2026, 10, 10, 10, 50, 0)
    off = _inject_prime(t_prime)
    t0 = _epoch(2026, 10, 10, 10, 59, 50)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", str(off + 10))
    t1 = _epoch(2026, 10, 10, 11, 0, 10)
    et.set_wall_time_for_tests(lambda: t1)
    mc.inject_live_for_tests("energy_wh", str(off + 60))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    by = {b["start"]: b for b in r.json()["today"]["buckets"]}
    assert by["2026-10-10T10:00:00+01:00"]["wh"] == 10
    assert by["2026-10-10T11:00:00+01:00"]["wh"] == 50


def test_e2e_in_progress_vs_partial_via_endpoint(client):
    t_start = _epoch(2026, 10, 10, 13, 0, 5)
    off = _inject_prime(t_start, 5_000_000)
    t_mid = _epoch(2026, 10, 10, 13, 55, 0)
    et.set_wall_time_for_tests(lambda: t_mid)
    mc.inject_live_for_tests("energy_wh", str(off + 200))
    t_cur = _epoch(2026, 10, 10, 14, 5, 0)
    et.set_wall_time_for_tests(lambda: t_cur)
    mc.inject_live_for_tests("energy_wh", str(off + 300))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    body = r.json()
    cur = [b for b in body["today"]["buckets"] if b["in_progress"]]
    assert len(cur) == 1
    assert cur[0]["start"] == "2026-10-10T14:00:00+01:00"
    assert cur[0]["partial"] is False
    early = body["today"]["buckets"][0]
    assert early["partial"] is True and early["in_progress"] is False


def test_e2e_current_hour_always_included(client):
    t0 = _epoch(2026, 10, 10, 16, 45, 0)
    _inject_prime(t0, 8_000_000)
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    starts = [b["start"] for b in r.json()["today"]["buckets"]]
    assert "2026-10-10T16:00:00+01:00" in starts
    assert r.json()["today"]["buckets"][-1]["in_progress"] is True


def test_e2e_wh_exposed_alongside_kwh(client):
    t0 = _epoch(2026, 10, 10, 9, 0, 0)
    off = _inject_prime(t0, 7_000_000)
    et.set_wall_time_for_tests(lambda: t0 + 120)
    mc.inject_live_for_tests("energy_wh", str(off + 500))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    hit = [b for b in r.json()["today"]["buckets"] if b.get("wh") == 500]
    assert hit and hit[0]["kwh"] == 0.5


# --- Unit / helper (lazy energy_hours; ImportError on true 4ae9447) ---


def test_dst_spring_23_hours_helper():
    """Pure helper: list_hour_starts enum (full day = 23)."""
    eh = _eh()
    starts = eh.list_hour_starts("2026-03-29", LX)
    assert len(starts) == 23
    assert starts[0] == "2026-03-29T00:00:00+00:00"
    assert starts[1] == "2026-03-29T02:00:00+01:00"
    assert not any(s.startswith("2026-03-29T01:") for s in starts)


def test_dst_fall_25_hours_helper():
    """Pure helper: list_hour_starts enum (full day = 25)."""
    eh = _eh()
    starts = eh.list_hour_starts("2026-10-25", LX)
    assert len(starts) == 25
    assert "2026-10-25T01:00:00+01:00" in starts
    assert "2026-10-25T01:00:00+00:00" in starts


def test_absorb_step_not_in_any_hour_unit():
    eh = _eh()
    t0 = _epoch(2026, 10, 10, 10, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", "6288000")
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", "6288231")
    assert et.fine_seen() is True
    body = eh.snapshot_hours(6288231.0)
    assert body is not None
    assert sum(b["wh"] for b in body["today"]["buckets"]) == 0


def test_coarse_hold_no_hour_advance_unit():
    eh = _eh()
    t0 = _epoch(2026, 10, 10, 10, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", "6288000")
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", "6288231")
    et.set_wall_time_for_tests(lambda: t0 + 70)
    mc.inject_live_for_tests("energy_wh", "6288331")
    before = eh.export_for_persist()
    wh_before = sum(
        b["wh"]
        for d in (before or {}).get("days", {}).values()
        for b in d.get("buckets", [])
    )
    et.set_wall_time_for_tests(lambda: t0 + 80)
    assert et.on_live_energy(6288000.0, when=t0 + 80) is True
    after = eh.export_for_persist()
    wh_after = sum(
        b["wh"]
        for d in (after or {}).get("days", {}).values()
        for b in d.get("buckets", [])
    )
    assert wh_after == wh_before


def test_confirm_hold_no_hour_advance_until_accept_unit():
    eh = _eh()
    t0 = _epoch(2026, 10, 10, 12, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    assert et.on_live_energy(1_000_000.0, when=t0)
    et.set_wall_time_for_tests(lambda: t0 + 60)
    assert et.on_live_energy(1_000_100.0, when=t0 + 60)
    wh1 = sum(b["wh"] for b in eh._days.get("2026-10-10", {}).values())
    et.set_wall_time_for_tests(lambda: t0 + 120)
    assert et.on_live_energy(1_500_000.0, when=t0 + 120) is False
    wh2 = sum(b["wh"] for b in eh._days.get("2026-10-10", {}).values())
    assert wh2 == wh1


def test_boundary_attributes_to_later_hour_unit():
    eh = _eh()
    t_prime = _epoch(2026, 10, 10, 10, 50, 0)
    off = _prime_fine(t_prime)
    t0 = _epoch(2026, 10, 10, 10, 59, 50)
    et.set_wall_time_for_tests(lambda: t0)
    assert et.on_live_energy(float(off + 10), when=t0)
    t1 = _epoch(2026, 10, 10, 11, 0, 10)
    et.set_wall_time_for_tests(lambda: t1)
    assert et.on_live_energy(float(off + 60), when=t1)
    day = eh._days["2026-10-10"]
    assert day.get("2026-10-10T10:00:00+01:00", {}).get("wh", 0) == 10
    assert day.get("2026-10-10T11:00:00+01:00", {}).get("wh", 0) == 50


def test_restore_drops_garbage_hours_unit():
    eh = _eh()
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
    assert eh._days["2026-10-10"]["2026-10-10T10:00:00+01:00"]["wh"] == 50
    assert "2026-10-10T11:00:00+01:00" not in eh._days["2026-10-10"]


def test_persist_bounded_today_yesterday_only_unit():
    eh = _eh()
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
    assert "2026-10-10" in exp["days"]
    assert "2026-10-08" not in exp["days"]
    n = sum(len(d["buckets"]) for d in exp["days"].values())
    assert n <= eh.MAX_BUCKET_ENTRIES


def test_hours_save_does_not_block_loop(monkeypatch, tmp_path):
    """v0.78 lesson: persist via to_thread; loop stall < 0.1 s."""
    eh = _eh()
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
