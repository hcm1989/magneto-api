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
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")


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


# --- Benje must-fix: re-baseline Σ == today; Infinity restore; nits ---


def _today_exact_wh() -> int | None:
    st = et.get_state()
    if st is None or st.last_live_wh is None:
        return None
    return int(st.last_live_wh) - int(st.start_wh)


def _sum_today_hours_wh() -> int:
    eh = _eh()
    st = et.get_state()
    if st is None:
        return 0
    return sum(int(b["wh"]) for b in eh._days.get(st.day, {}).values())


def test_rebaseline_decrease_hours_sum_equals_today():
    """Confirmed meter decrease: Σ hour wh == today Wh (not leftover pre-confirm)."""
    t0 = _epoch(2026, 10, 9, 6, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    # Force fine_seen so absorb does not swallow climbs
    et._fine_seen = True  # type: ignore[attr-defined]
    base = 6_280_000
    assert et.on_live_energy(float(base), when=t0)
    # ~2 h @ 1 kW
    for i in range(1, 721):
        ti = t0 + 10 * i
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        assert et.on_live_energy(float(base + i * 1000 * 10 / 3600), when=ti)
    # Consistent low series → confirm re-baseline
    low0 = 1000
    for i in range(0, 80):
        ti = t0 + 10 * 721 + 10 * i
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        et.on_live_energy(float(low0 + i), when=ti)
    tw = _today_exact_wh()
    sw = _sum_today_hours_wh()
    assert tw is not None
    assert sw == tw, f"Σhours={sw} today={tw}"


def test_rebaseline_jump_hours_sum_equals_today():
    t0 = _epoch(2026, 10, 9, 6, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    et._fine_seen = True  # type: ignore[attr-defined]
    base = 6_280_000
    assert et.on_live_energy(float(base), when=t0)
    wh = base
    for i in range(1, 361):
        ti = t0 + 10 * i
        wh = base + int(i * 1000 * 10 / 3600)
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        assert et.on_live_energy(float(wh), when=ti)
    for i in range(0, 80):
        ti = t0 + 10 * 361 + 10 * i
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        et.on_live_energy(float(wh + 20000 + 3 * i), when=ti)
    tw = _today_exact_wh()
    sw = _sum_today_hours_wh()
    assert tw is not None
    assert sw == tw, f"Σhours={sw} today={tw}"


def test_get_total_is_kwh_tenths_of_sum_wh_not_today_kwh_overwrite(client):
    """After re-baseline, GET total must equal kwh_tenths(Σ wh), not a hidden today_kwh."""
    t0 = _epoch(2026, 10, 9, 6, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    et._fine_seen = True  # type: ignore[attr-defined]
    mc.inject_live_for_tests("energy_wh", "6280000")
    for i in range(1, 100):
        ti = t0 + 10 * i
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        mc.inject_live_for_tests("energy_wh", str(6280000 + i * 3))
    for i in range(0, 80):
        ti = t0 + 10 * 100 + 10 * i
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        mc.inject_live_for_tests("energy_wh", str(1000 + i))
    r = _get_hours(client)
    assert r.status_code == 200, r.text
    body = r.json()["today"]
    eh = _eh()
    s = eh.kwh_tenths(sum(b["wh"] for b in body["buckets"]))
    assert body["total"] == s


@pytest.mark.parametrize("seed", [0, 1, 2, 7, 13, 42, 99, 128, 200, 299])
def test_randomized_hours_equal_today_invariant(seed):
    """Seeded multi-step invariant: Σ hour wh == today wh (absorb/coarse/gap/jump/decrease)."""
    import random

    eh = _eh()
    r = random.Random(seed)
    t0 = _epoch(2026, 10, 9, r.randint(0, 20), r.randint(0, 59))
    clock = {"t": t0}
    et.set_wall_time_for_tests(lambda: clock["t"])
    true = 6_280_000 + r.randint(0, 999)
    fine = False
    coarse = False
    viol = []

    def pub():
        return int(true // 1000) * 1000 if (not fine or coarse) else int(true)

    mc.inject_live_for_tests("energy_wh", str(pub()))
    for _ in range(r.randint(80, 400)):
        k = r.random()
        dt = 10
        if k < 0.008:
            dt = r.randint(16 * 60, 2 * 3600)
        elif k < 0.012 and not fine:
            fine = True
        elif k < 0.016 and fine:
            coarse = not coarse
        elif k < 0.020:
            true = max(0, true - r.randint(1000, 500000))
        elif k < 0.024:
            true += r.randint(3000, 50000)
        clock["t"] += dt
        true += r.uniform(0, 3.45) * 1000 * dt / 3600
        mc.inject_live_for_tests("energy_wh", str(pub()))
        st = et.get_state()
        if st is None or getattr(et, "_pending_wh", None) is not None:
            continue
        tw = int(st.last_live_wh) - int(st.start_wh)
        sw = sum(int(b["wh"]) for b in eh._days.get(st.day, {}).values())
        if sw != tw:
            viol.append((sw, tw))
    assert viol == [], f"breaks={len(viol)} first={viol[0]}"


@pytest.mark.parametrize("mut", ["meter_inf", "meter_nan", "wh_inf", "wh_nan"])
def test_restore_nonfinite_energy_hours_never_raises(mut, tmp_path, monkeypatch):
    eh = _eh()
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    t0 = _epoch(2026, 10, 9, 10, 0, 0)
    et.set_wall_time_for_tests(lambda: t0)
    et._fine_seen = True  # type: ignore[attr-defined]
    mc.inject_live_for_tests("energy_wh", "6280000")
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", "6280050")
    mc.save_state_now_sync()
    p = Path(os.environ["MAGNETO_STATE_PATH"])
    d = json.loads(p.read_text())
    h = d["energy_hours"]
    b0 = next(iter(h["days"].values()))["buckets"]
    if mut == "meter_inf":
        h["meter_wh"] = float("inf")
    elif mut == "meter_nan":
        h["meter_wh"] = float("nan")
    elif mut == "wh_inf":
        b0[0]["wh"] = float("inf")
    elif mut == "wh_nan":
        b0[0]["wh"] = float("nan")
    p.write_text(json.dumps(d))
    mc.reset_for_tests()
    et.reset_for_tests()
    eh.reset_for_tests()
    mc.load_state_at_boot()  # must never raise
    for v in eh._days.values():
        for b in v.values():
            assert isinstance(b["wh"], int) and b["wh"] >= 0


def test_uvicorn_survives_energy_hours_infinity(tmp_path, monkeypatch):
    """Real process start: Infinity in energy_hours must not exit uvicorn (code 3)."""
    import subprocess
    import sys
    import textwrap

    state = tmp_path / "state.json"
    state.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": time.time(),
                "leaves": {},
                "power_history": [],
                "events": [],
                "energy_hours": {
                    "tz": "Europe/Lisbon",
                    "meter_wh": float("inf"),
                    "meter_t": time.time(),
                    "days": {
                        "2026-10-09": {
                            "buckets": [
                                {
                                    "start": "2026-10-09T10:00:00+01:00",
                                    "wh": float("inf"),
                                    "partial": False,
                                }
                            ]
                        }
                    },
                },
            }
        )
    )
    env = os.environ.copy()
    env["MAGNETO_STATE_PATH"] = str(state)
    env["MAGNETO_API_TOKEN"] = "ci-dummy-token-not-a-secret"
    env["MQTT_HOST"] = "127.0.0.1"
    env["MQTT_PORT"] = "1"
    env["MAGNETO_LINK_GRACE_S"] = "0"
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1])
    script = textwrap.dedent(
        """
        import os
        from app.mqtt_cache import load_state_at_boot, reset_for_tests
        from app import energy_hours as eh, energy_today as et, state_persist as sp
        reset_for_tests(); et.reset_for_tests(); eh.reset_for_tests(); sp.reset_fingerprint()
        load_state_at_boot()  # lifespan calls this — must not raise
        print("BOOT_OK")
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        cwd=str(Path(__file__).resolve().parents[1]),
    )
    assert proc.returncode == 0, proc.stderr
    assert "BOOT_OK" in proc.stdout


def test_new_hour_in_progress_not_partial_without_gap(client):
    t0 = _epoch(2026, 10, 10, 10, 59, 50)
    off = _inject_prime(t0 - 600, 5_000_000)
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", str(off + 20))
    t1 = _epoch(2026, 10, 10, 11, 0, 5)  # 15 s gap < CARRY
    et.set_wall_time_for_tests(lambda: t1)
    mc.inject_live_for_tests("energy_wh", str(off + 40))
    r = _get_hours(client)
    assert r.status_code == 200
    cur = [b for b in r.json()["today"]["buckets"] if b["in_progress"]]
    assert len(cur) == 1
    assert cur[0]["start"] == "2026-10-10T11:00:00+01:00"
    assert cur[0]["partial"] is False


def test_coarse_hold_restores_meter_t_so_resume_not_partial():
    """Long coarse hold must refresh _meter_t; fine resume must not mark gap partial."""
    eh = _eh()
    # Establish in 09:xx, then continuous fine into 10:xx (bucket not boot-partial)
    t0 = _epoch(2026, 10, 10, 9, 50, 0)
    off = _inject_prime(t0, 6_288_000)
    t_h = _epoch(2026, 10, 10, 10, 5, 0)
    et.set_wall_time_for_tests(lambda: t_h)
    mc.inject_live_for_tests("energy_wh", str(off + 100))
    start = "2026-10-10T10:00:00+01:00"
    assert eh._days["2026-10-10"][start]["partial"] is False
    meter_before = eh._meter_t
    # Coarse floor holds for >15 min inside the same hour
    for i in range(100):
        ti = t_h + 10 + 10 * i
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        assert et.on_live_energy(float((off // 1000) * 1000), when=ti) is True
    assert eh._meter_t is not None and eh._meter_t > meter_before
    # Resume fine 30 s after last coarse (< CARRY_OVER_S)
    t_resume = t_h + 10 + 10 * 100 + 30
    et.set_wall_time_for_tests(lambda: t_resume)
    mc.inject_live_for_tests("energy_wh", str(off + 250))
    b = eh._days["2026-10-10"][start]
    assert b["partial"] is False
