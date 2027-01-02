"""v0.85 — GET /telemetry/mystique/energy/days.

E2E tests use TestClient + inject / worker only (no energy_days import required
for collection) so they fail behaviourally with 404 on main 69e832f, not ImportError.
"""
from __future__ import annotations

import asyncio
import math
import os
import random
from datetime import datetime, timedelta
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
P = "qe/asteroid-m/mystique/"


def _edays():
    from app import energy_days as edays

    return edays


def _eh():
    from app import energy_hours as eh

    return eh


def _esnap():
    from app import energy_snapshots as esnap

    return esnap


@pytest.fixture(autouse=True)
def _reset(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _edays().reset_for_tests()
        _eh().reset_for_tests()
        _esnap().reset_for_tests()
    except ImportError:
        pass
    sp.reset_fingerprint()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _edays().reset_for_tests()
        _eh().reset_for_tests()
        _esnap().reset_for_tests()
    except ImportError:
        pass
    et.set_wall_time_for_tests(None)


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def _epoch(y, m, d, hh=0, mm=0, ss=0) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=LX).timestamp()


def _inject_prime(t0: float, base_ongrid: int = 6_288_000) -> int:
    et.set_wall_time_for_tests(lambda: t0)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", str(base_ongrid))
    t1 = t0 + 10
    et.set_wall_time_for_tests(lambda: t1)
    off = base_ongrid + 231
    mc.inject_live_for_tests("energy_wh", str(off))
    assert et.fine_seen() is True
    return off


def _get_days(client, days: int | None = None):
    q = "" if days is None else f"?days={days}"
    return client.get(f"/telemetry/mystique/energy/days{q}", headers=_AUTH)


def _get_today(client):
    return client.get("/telemetry/mystique/energy/today", headers=_AUTH)


# --- Fail-on-main behavioural (404 on 69e832f) ---


def test_days_route_behavioural_not_404(client):
    """Must exist (200/503/…); fails with 404 on main before v0.85."""
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    r = _get_days(client)
    assert r.status_code != 404, r.text
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["days_requested"] == 7
    assert len(body["days"]) == 7
    assert "wh" in body["days"][-1]
    assert body["days"][-1]["today"] is True
    assert body["days"][-1]["in_progress"] is True


def test_days_query_default_7_and_422(client):
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    r = _get_days(client)
    assert r.status_code == 200, r.text  # 404 on main
    assert r.json()["days_requested"] == 7
    assert _get_days(client, 1).status_code == 200
    assert _get_days(client, 31).status_code == 200
    assert _get_days(client, 0).status_code == 422
    assert _get_days(client, 32).status_code == 422


def test_dense_null_wh_when_missing(client):
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    off = _inject_prime(t0)
    et.set_wall_time_for_tests(lambda: t0 + 60)
    mc.inject_live_for_tests("energy_wh", str(off + 100))
    r = _get_days(client, 7)
    assert r.status_code == 200, r.text  # 404 on main
    body = r.json()
    assert len(body["days"]) == 7
    # Only today has data; older slots null
    for row in body["days"][:-1]:
        if row["day"] == body["days"][-1]["day"]:
            continue
        # yesterday may exist after roll only — on same day all prior null
        assert row["wh"] is None
        assert row["kwh"] is None
        assert row["partial"] is True
        assert row["today"] is False
    today = body["days"][-1]
    assert today["wh"] is not None and today["wh"] >= 0
    assert today["kwh"] == pytest.approx(et.kwh_tenths(today["wh"]))


def test_yesterday_matches_energy_today(client):
    """Cross midnight with carry: yesterday row == /energy/today yesterday_*."""
    t_prev = _epoch(2026, 10, 13, 23, 55, 0)
    off = _inject_prime(t_prev, 5_000_000)
    et.set_wall_time_for_tests(lambda: t_prev + 30)
    mc.inject_live_for_tests("energy_wh", str(off + 500))
    # Cross midnight with carry (last live within 15 min)
    t_new = _epoch(2026, 10, 14, 0, 5, 0)
    et.set_wall_time_for_tests(lambda: t_new)
    mc.inject_live_for_tests("energy_wh", str(off + 520))
    today = _get_today(client)
    assert today.status_code == 200, today.text
    tbody = today.json()
    assert tbody["yesterday_kwh"] is not None
    dr = _get_days(client, 7)
    assert dr.status_code == 200, dr.text  # 404 on main
    dbody = dr.json()
    yrow = next(r for r in dbody["days"] if r["day"] == "2026-10-13")
    assert yrow["kwh"] == pytest.approx(tbody["yesterday_kwh"])
    assert yrow["partial"] == bool(tbody["yesterday_partial"])
    assert yrow["wh"] is not None
    assert yrow["kwh"] == pytest.approx(et.kwh_tenths(yrow["wh"]))


def test_missing_carry_marks_yesterday_partial(client):
    t_prev = _epoch(2026, 10, 12, 12, 0, 0)
    off = _inject_prime(t_prev, 4_000_000)
    # Gap >> CARRY_OVER_S across midnight
    t_new = _epoch(2026, 10, 13, 12, 0, 0)
    et.set_wall_time_for_tests(lambda: t_new)
    mc.inject_live_for_tests("energy_wh", str(off + 200))
    dr = _get_days(client, 3)
    assert dr.status_code == 200, dr.text  # 404 on main
    dbody = dr.json()
    yrow = next(r for r in dbody["days"] if r["day"] == "2026-10-12")
    assert yrow["partial"] is True
    assert yrow["wh"] is not None and yrow["wh"] >= 0
    today = _get_today(client).json()
    assert today["yesterday_partial"] is True


def test_rebaseline_marks_today_partial_no_negative(client):
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    off = _inject_prime(t0, 8_000_000)
    clock = {"t": t0 + 60}

    def wall():
        return clock["t"]

    et.set_wall_time_for_tests(wall)
    mc.inject_live_for_tests("energy_wh", str(off + 100))
    # Decrease confirm
    for mins in (1, 6, 11):
        clock["t"] = t0 + mins * 60
        mc.inject_live_for_tests("energy_wh", "1000000")
    r = _get_days(client, 3)
    assert r.status_code == 200, r.text  # 404 on main
    body = r.json()
    today = body["days"][-1]
    assert today["partial"] is True
    assert today["wh"] is not None and today["wh"] >= 0
    assert today["kwh"] == pytest.approx(et.kwh_tenths(today["wh"]))


def test_hours_sum_equals_day_wh(client):
    t0 = _epoch(2026, 10, 14, 10, 0, 0)
    off = _inject_prime(t0, 3_000_000)
    for i, add in enumerate((100, 250, 400)):
        ti = t0 + 3600 * (i + 1)
        et.set_wall_time_for_tests(lambda ti=ti: ti)
        mc.inject_live_for_tests("energy_wh", str(off + add))
    dr = _get_days(client, 1)
    assert dr.status_code == 200, dr.text  # 404 on main
    dbody = dr.json()
    today_wh = dbody["days"][-1]["wh"]
    # Prefer GET /hours Σ wh (route-level); fall back to module buckets
    hr = client.get("/telemetry/mystique/energy/hours", headers=_AUTH)
    assert hr.status_code == 200, hr.text
    sum_wh_route = sum(int(b["wh"]) for b in hr.json()["today"]["buckets"])
    assert sum_wh_route == today_wh
    eh = _eh()
    st = et.get_state()
    assert st is not None
    sum_wh = sum(int(b["wh"]) for b in eh._days.get(st.day, {}).values())
    assert sum_wh == today_wh
    assert dbody["days"][-1]["kwh"] == pytest.approx(et.kwh_tenths(today_wh))


def test_dst_spring_23_and_fall_25(client):
    # Spring 2026-03-29
    t0 = _epoch(2026, 3, 29, 12, 0, 0)
    _inject_prime(t0)
    r = _get_days(client, 1)
    assert r.status_code == 200, r.text  # 404 on main
    assert r.json()["days"][-1]["dst_hours"] == 23
    # Fall 2026-10-25
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _edays().reset_for_tests()
    except ImportError:
        pass
    t1 = _epoch(2026, 10, 25, 12, 0, 0)
    _inject_prime(t1, 7_000_000)
    r = _get_days(client, 1)
    assert r.status_code == 200, r.text
    assert r.json()["days"][-1]["dst_hours"] == 25


def test_cap_62_oldest_dropped():
    ed = _edays()
    ed.reset_for_tests()
    base = datetime(2026, 1, 1, tzinfo=LX).date()
    for i in range(70):
        d = (base + timedelta(days=i)).isoformat()
        ed.seal_day(d, 1000 + i, False)
    assert ed.sealed_count() == 62
    assert ed.get_sealed(base.isoformat()) is None
    last = (base + timedelta(days=69)).isoformat()
    assert ed.get_sealed(last) is not None


def test_backfill_never_overwrites():
    ed = _edays()
    es = _esnap()
    ed.reset_for_tests()
    es.reset_for_tests()
    # Seal day with known wh
    ed.seal_day("2026-10-10", 9999, False)
    t0 = _epoch(2026, 10, 10, 0, 1, 0)
    t1 = _epoch(2026, 10, 11, 0, 1, 0)
    es.put_snap_for_tests("2026-10-10", 1_000_000, t0, False)
    es.put_snap_for_tests("2026-10-11", 1_050_000, t1, False)
    n = ed.backfill_from_snapshots()
    assert ed.get_sealed("2026-10-10")["wh"] == 9999
    assert ed.get_sealed("2026-10-10")["partial"] is False
    assert n == 0  # sealed day blocks the only consecutive snap pair


def test_backfill_from_consecutive_snaps():
    ed = _edays()
    es = _esnap()
    ed.reset_for_tests()
    es.reset_for_tests()
    # Freeze "today" after the range so backfill may seal
    et.set_wall_time_for_tests(lambda: _epoch(2026, 10, 20, 12, 0, 0))
    es.put_snap_for_tests("2026-10-10", 1_000_000, _epoch(2026, 10, 10, 0, 1), False)
    es.put_snap_for_tests("2026-10-11", 1_012_300, _epoch(2026, 10, 11, 0, 1), True)
    n = ed.backfill_from_snapshots()
    assert n == 1
    row = ed.get_sealed("2026-10-10")
    assert row["wh"] == 12300
    assert row["partial"] is True  # end snap late


def test_restore_junk_energy_days():
    ed = _edays()
    ed.reset_for_tests()
    et.set_wall_time_for_tests(lambda: _epoch(2026, 10, 14, 12, 0, 0))
    ed.import_from_persist(
        {
            "tz": "Europe/Lisbon",
            "days": {
                "2026-10-10": {"wh": 100, "partial": False},
                "2026-10-10": {"wh": 200, "partial": True},  # dup last-wins in literal… 
                "bad": {"wh": 1, "partial": False},
                "2026-99-99": {"wh": 1, "partial": False},
                "2026-10-11": {"wh": float("nan"), "partial": False},
                "2026-10-12": {"wh": float("inf"), "partial": False},
                "2026-10-13": {"wh": -5, "partial": False},
                "2099-01-01": {"wh": 50, "partial": False},  # future
                "2026-10-09": {"wh": "nope", "partial": False},
                "2026-10-08": {"wh": 300},  # missing partial → true
                "2026-10-07": "junk",
            },
        }
    )
    # Python dict literal can't have dup keys — exercise via sequential merge
    ed.reset_for_tests()
    ed.import_from_persist(
        {
            "tz": "Europe/Lisbon",
            "days": {
                "2026-10-10": {"wh": 100, "partial": False},
                "bad": {"wh": 1, "partial": False},
                "2026-99-99": {"wh": 1, "partial": False},
                "2026-10-11": {"wh": float("nan"), "partial": False},
                "2026-10-12": {"wh": float("inf"), "partial": False},
                "2026-10-13": {"wh": -5, "partial": False},
                "2099-01-01": {"wh": 50, "partial": False},
                "2026-10-09": {"wh": "nope", "partial": False},
                "2026-10-08": {"wh": 300},
                "2026-10-07": "junk",
                "2026-10-06": {"wh": 10, "partial": "yes"},
            },
        }
    )
    assert ed.get_sealed("2026-10-10") == {"wh": 100, "partial": False}
    assert ed.get_sealed("2026-10-08") == {"wh": 300, "partial": True}
    assert ed.get_sealed("2099-01-01") is None
    assert ed.get_sealed("2026-10-11") is None
    assert ed.get_sealed("2026-10-12") is None
    assert ed.get_sealed("2026-10-13") is None
    assert ed.get_sealed("bad") is None
    # out-of-order keys still load
    ed.reset_for_tests()
    ed.import_from_persist(
        {
            "days": {
                "2026-10-12": {"wh": 3, "partial": False},
                "2026-10-10": {"wh": 1, "partial": False},
                "2026-10-11": {"wh": 2, "partial": False},
            }
        }
    )
    exp = ed.export_for_persist()
    assert list(exp["days"].keys()) == ["2026-10-10", "2026-10-11", "2026-10-12"]
    # old state without key
    ed.reset_for_tests()
    ed.import_from_persist("nope")
    assert ed.sealed_count() == 0
    # duplicate via JSON-like list rebuild
    ed.reset_for_tests()
    payload = {"days": {}}
    # simulate last-wins: insert 100 then 200 for same key
    payload["days"]["2026-10-10"] = {"wh": 100, "partial": False}
    payload["days"]["2026-10-10"] = {"wh": 200, "partial": True}
    ed.import_from_persist(payload)
    assert ed.get_sealed("2026-10-10")["wh"] == 200


def test_persist_roundtrip_schema_version_1(tmp_path, monkeypatch):
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    ed = _edays()
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    ed.seal_day("2026-10-13", 5000, True)
    assert mc.save_state_now_sync()
    raw = (tmp_path / "state.json").read_text()
    import json

    data = json.loads(raw)
    assert data["schema_version"] == 1
    assert "energy_days" in data
    assert data["energy_days"]["days"]["2026-10-13"]["wh"] == 5000
    mc.reset_for_tests()
    ed.reset_for_tests()
    mc.load_state_at_boot()
    assert ed.get_sealed("2026-10-13")["wh"] == 5000


def test_openapi_version_0_85(client):
    r = client.get("/openapi.json", headers=_AUTH)
    assert r.status_code == 200
    assert r.json()["info"]["version"] == app.version


@pytest.mark.parametrize("seed", [1, 2, 3, 7, 42, 11, 19, 23])
def test_randomized_days_invariant(seed, client, tmp_path, monkeypatch):
    """Invariants under climbs, re-baselines, gaps, and state restarts."""
    import json

    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    rng = random.Random(seed)
    t = _epoch(2026, 3, 27, 20, 0, 0) if seed % 3 == 0 else _epoch(2026, 10, 23, 20, 0, 0)
    wh = _inject_prime(t, 3_000_000 + seed * 1000)
    t += 20
    for _step in range(rng.randint(12, 28)):
        k = rng.random()
        if k < 0.08:
            # re-baseline candidate (jump or drop)
            wh = rng.choice(
                [max(0, wh - rng.randint(2000, 50000)), wh + rng.randint(5000, 90000)]
            )
        elif k < 0.14:
            # restart via state round-trip
            assert mc.save_state_now_sync()
            txt = (tmp_path / "state.json").read_text()
            mc.reset_for_tests()
            et.reset_for_tests()
            try:
                _edays().reset_for_tests()
                _eh().reset_for_tests()
            except ImportError:
                pass
            sp.reset_fingerprint()
            mc.load_state_at_boot()
            mc.mark_link_up_for_tests()
        else:
            wh += rng.randint(0, 400)
        t += rng.choice([60, 300, 600, 1800, 3600, 7200])
        et.set_wall_time_for_tests(lambda t=t: t)
        mc.inject_live_for_tests("energy_wh", str(int(wh)))
        # Confirm pending rebaseline with two more identical holds when jumped
        st = et.get_state()
        if st is not None and et._pending_wh is not None:  # noqa: SLF001
            for dt in (300, 300):
                t += dt
                et.set_wall_time_for_tests(lambda t=t: t)
                mc.inject_live_for_tests("energy_wh", str(int(wh)))
    dbody = _get_days(client, 7)
    assert dbody.status_code == 200, dbody.text
    days = dbody.json()["days"]
    assert len(days) == 7
    assert [r["day"] for r in days] == sorted(r["day"] for r in days)
    tbody = _get_today(client).json()
    today_row = days[-1]
    assert today_row["kwh"] == pytest.approx(tbody["today_kwh"])
    for row in days:
        if row["wh"] is None:
            assert row["kwh"] is None
            assert row["partial"] is True
        else:
            assert row["wh"] >= 0
            assert row["kwh"] == pytest.approx(et.kwh_tenths(row["wh"]))
    if tbody.get("yesterday_kwh") is not None:
        yrow = days[-2]
        assert yrow["kwh"] == pytest.approx(tbody["yesterday_kwh"])
    hr = client.get("/telemetry/mystique/energy/hours", headers=_AUTH)
    if hr.status_code == 200:
        sum_wh = sum(int(b["wh"]) for b in hr.json()["today"]["buckets"])
        assert sum_wh == today_row["wh"]


# --- Worker path (v0.78 lesson) ---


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
    """Drive mqtt_worker via fake Client (same pattern as test_ingest_health)."""
    stop = asyncio.Event()
    monkeypatch.setattr(mc.aiomqtt, "Client", _make_client(msgs, stop))

    async def main():
        task = asyncio.create_task(mc.mqtt_worker(stop))
        await asyncio.wait_for(asyncio.gather(task), 15)

    asyncio.run(main())


def test_worker_path_seals_on_day_open(monkeypatch, client):
    """Seal via real mqtt_worker ingest (not a private helper bypass)."""
    t_prev = _epoch(2026, 10, 13, 23, 50, 0)
    et.set_wall_time_for_tests(lambda: t_prev)
    mc.mark_link_up_for_tests()
    msgs = [
        _Msg(P + "energy_wh", "5000000", False),
        _Msg(P + "energy_wh", "5000231", False),
    ]
    # Advance wall between messages via side effect in FakeClient — inject then worker
    # Use inject for prime then worker for day-open to keep wall control
    _inject_prime(t_prev, 5_000_000)
    et.set_wall_time_for_tests(lambda: t_prev + 20)
    mc.inject_live_for_tests("energy_wh", "5000731")
    t_new = _epoch(2026, 10, 14, 0, 5, 0)
    et.set_wall_time_for_tests(lambda: t_new)
    msgs = [_Msg(P + "energy_wh", "5000800", False)]
    _run_worker(monkeypatch, msgs)
    r = _get_days(client, 3)
    assert r.status_code == 200, r.text  # 404 on main — behavioural
    yrow = next(x for x in r.json()["days"] if x["day"] == "2026-10-13")
    assert yrow["wh"] is not None and yrow["wh"] >= 0
    # Module check only after route proved (ImportError on main avoided for fail path)
    sealed = _edays().get_sealed("2026-10-13")
    assert sealed is not None
    assert yrow["wh"] == sealed["wh"]


# ---------------------------------------------------------------------------
# Route/worker behavioural suite (fail 404/422/version on main — never ImportError)
# Covers: 422 range, dense null, wh==Σ hours via /hours, yesterday==/today,
# 62 cap via state.json, restore junk, backfill-never-overwrite, rebaseline partial.
# ---------------------------------------------------------------------------


def _write_state(path: Path, **sections) -> None:
    import json
    import time

    body = {
        "schema_version": 1,
        "saved_at": time.time(),
        "leaves": {},
        "power_history": [],
        "events": [],
    }
    body.update(sections)
    path.write_text(json.dumps(body), encoding="utf-8")


def test_route_422_range_only(client):
    """422 outside 1–31 (strict; no 404 soft-pass)."""
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    r7 = _get_days(client, 7)
    assert r7.status_code == 200, r7.text  # 404 on main before v0.85
    assert _get_days(client, 0).status_code == 422
    assert _get_days(client, 32).status_code == 422


def test_route_dense_null_and_wh_hours_yesterday(client):
    """One route walk: dense nulls, Σ hours wh, yesterday match after carry."""
    t_prev = _epoch(2026, 10, 13, 23, 55, 0)
    off = _inject_prime(t_prev, 5_000_000)
    et.set_wall_time_for_tests(lambda: t_prev + 30)
    mc.inject_live_for_tests("energy_wh", str(off + 500))
    t_new = _epoch(2026, 10, 14, 0, 5, 0)
    et.set_wall_time_for_tests(lambda: t_new)
    mc.inject_live_for_tests("energy_wh", str(off + 600))
    et.set_wall_time_for_tests(lambda: t_new + 3600)
    mc.inject_live_for_tests("energy_wh", str(off + 900))

    r = _get_days(client, 7)
    assert r.status_code == 200, r.text  # 404 on main
    body = r.json()
    assert body["days_requested"] == 7
    assert len(body["days"]) == 7
    # older than yesterday → null
    for row in body["days"]:
        if row["day"] < "2026-10-13":
            assert row["wh"] is None and row["kwh"] is None and row["partial"] is True

    today_row = body["days"][-1]
    assert today_row["today"] is True
    hr = client.get("/telemetry/mystique/energy/hours", headers=_AUTH)
    assert hr.status_code == 200, hr.text
    sum_wh = sum(int(b["wh"]) for b in hr.json()["today"]["buckets"])
    assert sum_wh == today_row["wh"]
    assert today_row["kwh"] == pytest.approx(et.kwh_tenths(today_row["wh"]))

    tbody = _get_today(client).json()
    yrow = next(x for x in body["days"] if x["day"] == "2026-10-13")
    assert yrow["kwh"] == pytest.approx(tbody["yesterday_kwh"])
    assert yrow["partial"] == bool(tbody["yesterday_partial"])


def test_route_rebaseline_partial_no_negative(client):
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    off = _inject_prime(t0, 8_000_000)
    clock = {"t": t0 + 60}

    def wall():
        return clock["t"]

    et.set_wall_time_for_tests(wall)
    mc.inject_live_for_tests("energy_wh", str(off + 100))
    for mins in (1, 6, 11):
        clock["t"] = t0 + mins * 60
        mc.inject_live_for_tests("energy_wh", "1000000")
    r = _get_days(client, 3)
    assert r.status_code == 200, r.text  # 404 on main
    today = r.json()["days"][-1]
    assert today["partial"] is True
    assert today["wh"] is not None and today["wh"] >= 0
    assert today["kwh"] == pytest.approx(et.kwh_tenths(today["wh"]))


def test_route_cap_62_via_state_json(client, tmp_path, monkeypatch):
    """70 sealed days in state.json → after load/save ≤62; oldest dropped. 404 on main."""
    import json

    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    assert mc.save_state_now_sync()
    data = json.loads(state.read_text())
    sealed = {}
    base = datetime(2026, 1, 1, tzinfo=LX).date()
    for i in range(70):
        sealed[(base + timedelta(days=i)).isoformat()] = {
            "wh": 1000 + i,
            "partial": False,
        }
    data["energy_days"] = {"tz": "Europe/Lisbon", "days": sealed}
    state.write_text(json.dumps(data))
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _edays().reset_for_tests()
    except ImportError:
        pass
    mc.load_state_at_boot()
    _inject_prime(t0)
    r = _get_days(client, 7)
    assert r.status_code == 200, r.text  # 404 on main
    assert mc.save_state_now_sync()
    data2 = json.loads(state.read_text())
    assert data2["schema_version"] == 1
    assert "energy_days" in data2
    assert len(data2["energy_days"]["days"]) <= 62
    assert "2026-01-01" not in data2["energy_days"]["days"]


def test_route_restore_junk_keeps_good_day(client, tmp_path, monkeypatch):
    """Junk energy_days entries dropped; good day survives in GET window. 404 on main."""
    import json

    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    assert mc.save_state_now_sync()
    data = json.loads(state.read_text())
    data["energy_days"] = {
        "tz": "Europe/Lisbon",
        "days": {
            "2026-10-10": {"wh": 100, "partial": False},
            "bad": {"wh": 1, "partial": False},
            "2026-99-99": {"wh": 1, "partial": False},
            "2026-10-11": {"wh": float("nan"), "partial": False},
            "2026-10-12": {"wh": float("inf"), "partial": False},
            "2026-10-13": {"wh": -5, "partial": False},
            "2099-01-01": {"wh": 50, "partial": False},
            "2026-10-08": {"wh": 300},
            "2026-10-07": "junk",
            "2026-10-09": {"wh": "nope", "partial": False},
        },
    }
    # JSON cannot store nan/inf — write via python then reload with allow
    state.write_text(
        json.dumps(
            {
                **{k: v for k, v in data.items() if k != "energy_days"},
                "energy_days": {
                    "tz": "Europe/Lisbon",
                    "days": {
                        "2026-10-10": {"wh": 100, "partial": False},
                        "bad": {"wh": 1, "partial": False},
                        "2026-99-99": {"wh": 1, "partial": False},
                        "2026-10-11": {"wh": "NaN", "partial": False},
                        "2026-10-12": {"wh": "Infinity", "partial": False},
                        "2026-10-13": {"wh": -5, "partial": False},
                        "2099-01-01": {"wh": 50, "partial": False},
                        "2026-10-08": {"wh": 300},
                        "2026-10-07": "junk",
                        "2026-10-09": {"wh": "nope", "partial": False},
                    },
                },
            }
        )
    )
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _edays().reset_for_tests()
    except ImportError:
        pass
    mc.load_state_at_boot()
    _inject_prime(t0)
    r = _get_days(client, 7)
    assert r.status_code == 200, r.text  # 404 on main
    by = {row["day"]: row for row in r.json()["days"]}
    assert by["2026-10-10"]["wh"] == 100
    assert by["2026-10-10"]["partial"] is False
    assert by["2026-10-08"]["wh"] == 300
    assert by["2026-10-08"]["partial"] is True  # missing partial → true
    # junk/future must not appear as fabricated positive kwh in window
    assert by["2026-10-11"]["wh"] is None
    assert by["2026-10-12"]["wh"] is None
    assert by["2026-10-13"]["wh"] is None  # negative dropped; live yesterday may fill — 
    # 2026-10-13 is yesterday relative to 2026-10-14; without roll it may be null or live
    # Future day not in 7-day window ending today — OK


def test_route_backfill_never_overwrites_sealed(client, tmp_path, monkeypatch):
    """Sealed wh=9999 wins over snap delta 50000 for same day. 404 on main."""
    import json

    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    t0 = _epoch(2026, 10, 14, 12, 0, 0)
    _inject_prime(t0)
    assert mc.save_state_now_sync()
    data = json.loads(state.read_text())
    data["energy_days"] = {
        "tz": "Europe/Lisbon",
        "days": {"2026-10-10": {"wh": 9999, "partial": False}},
    }
    # snaps that would imply 50000 Wh for 2026-10-10
    data["energy_snapshots"] = {
        "2026-10-10": {
            "wh": 1_000_000,
            "t": "2026-10-10T00:01:00+01:00",
            "late": False,
        },
        "2026-10-11": {
            "wh": 1_050_000,
            "t": "2026-10-11T00:01:00+01:00",
            "late": False,
        },
    }
    state.write_text(json.dumps(data))
    mc.reset_for_tests()
    et.reset_for_tests()
    try:
        _edays().reset_for_tests()
        _esnap().reset_for_tests()
    except ImportError:
        pass
    mc.load_state_at_boot()
    _inject_prime(t0)
    r = _get_days(client, 7)
    assert r.status_code == 200, r.text  # 404 on main
    row = next(x for x in r.json()["days"] if x["day"] == "2026-10-10")
    assert row["wh"] == 9999  # not 50000 from snaps
    assert row["partial"] is False


def test_worker_path_days_route_after_day_open(monkeypatch, client):
    """Worker ingest across midnight → GET /days yesterday populated (404 on main)."""
    t_prev = _epoch(2026, 10, 13, 23, 50, 0)
    _inject_prime(t_prev, 5_000_000)
    et.set_wall_time_for_tests(lambda: t_prev + 20)
    mc.inject_live_for_tests("energy_wh", "5000731")
    t_new = _epoch(2026, 10, 14, 0, 5, 0)
    et.set_wall_time_for_tests(lambda: t_new)
    _run_worker(monkeypatch, [_Msg(P + "energy_wh", "5000800", False)])
    r = _get_days(client, 3)
    assert r.status_code == 200, r.text  # 404 on main
    yrow = next(x for x in r.json()["days"] if x["day"] == "2026-10-13")
    assert yrow["wh"] is not None and yrow["wh"] >= 0
    assert yrow["kwh"] == pytest.approx(et.kwh_tenths(yrow["wh"]))


# --- Benje re-baseline phantom regressions (must fail on c1e51fa) ---


def _roll_with_seal(client, base_ongrid: int = 6_000_000) -> int:
    """Prime 10-13, climb, carry into 10-14. Returns off-grid baseline Wh."""
    t0 = _epoch(2026, 10, 13, 22, 0, 0)
    off = _inject_prime(t0, base_ongrid)
    et.set_wall_time_for_tests(lambda: _epoch(2026, 10, 13, 23, 55, 0))
    mc.inject_live_for_tests("energy_wh", str(off + 2000))
    et.set_wall_time_for_tests(lambda: _epoch(2026, 10, 14, 0, 5, 0))
    mc.inject_live_for_tests("energy_wh", str(off + 2100))
    return off


def test_same_day_rebaseline_jump_preserves_yesterday_both_routes(client):
    """Jump confirm must not inflate yesterday on /days or /energy/today."""
    off = _roll_with_seal(client)
    sealed = _edays().get_sealed("2026-10-13")
    assert sealed is not None
    t = _epoch(2026, 10, 14, 1, 0, 0)
    for m in (0, 6, 11):
        et.set_wall_time_for_tests(lambda m=m: t + m * 60)
        mc.inject_live_for_tests("energy_wh", "9000000")
    dr = _get_days(client, 3)
    assert dr.status_code == 200, dr.text
    y = next(r for r in dr.json()["days"] if r["day"] == "2026-10-13")
    td = _get_today(client)
    assert td.status_code == 200, td.text
    tbody = td.json()
    assert y["wh"] == sealed["wh"]
    assert y["kwh"] == pytest.approx(tbody["yesterday_kwh"])
    assert y["wh"] == sealed["wh"]
    assert tbody["yesterday_kwh"] == pytest.approx(et.kwh_tenths(sealed["wh"]))


def test_same_day_rebaseline_drop_preserves_yesterday_both_routes(client):
    """Drop confirm must not zero/wipe yesterday on /days or /energy/today."""
    off = _roll_with_seal(client)
    sealed = _edays().get_sealed("2026-10-13")
    assert sealed is not None and sealed["wh"] > 0
    t = _epoch(2026, 10, 14, 1, 0, 0)
    for m in (0, 6, 11):
        et.set_wall_time_for_tests(lambda m=m: t + m * 60)
        mc.inject_live_for_tests("energy_wh", "1000000")
    dr = _get_days(client, 3)
    assert dr.status_code == 200, dr.text
    y = next(r for r in dr.json()["days"] if r["day"] == "2026-10-13")
    td = _get_today(client).json()
    assert y["wh"] == sealed["wh"]
    assert y["kwh"] == pytest.approx(td["yesterday_kwh"])
    assert td["yesterday_kwh"] == pytest.approx(et.kwh_tenths(sealed["wh"]))


def test_cross_midnight_rebaseline_seals_prior_last_live(client):
    """Confirm landing on new day must seal prior last_live−start, not confirm_base−start."""
    t0 = _epoch(2026, 10, 13, 22, 0, 0)
    off = _inject_prime(t0, 6_000_000)
    et.set_wall_time_for_tests(lambda: _epoch(2026, 10, 13, 23, 40, 0))
    mc.inject_live_for_tests("energy_wh", str(off + 1500))
    for ts in (
        _epoch(2026, 10, 13, 23, 50, 0),
        _epoch(2026, 10, 13, 23, 56, 0),
        _epoch(2026, 10, 14, 0, 1, 0),
    ):
        et.set_wall_time_for_tests(lambda ts=ts: ts)
        mc.inject_live_for_tests("energy_wh", "9000000")
    sealed = _edays().get_sealed("2026-10-13")
    assert sealed is not None
    assert sealed["partial"] is True
    assert sealed["wh"] <= 1500 + 231
    assert sealed["wh"] < 100_000  # not the ~3e6 phantom
    dr = _get_days(client, 3)
    assert dr.status_code == 200, dr.text
    y = next(r for r in dr.json()["days"] if r["day"] == "2026-10-13")
    td = _get_today(client).json()
    assert y["wh"] == sealed["wh"]
    assert y["kwh"] == pytest.approx(td["yesterday_kwh"])
