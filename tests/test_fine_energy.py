"""v0.79 — finer Mystique energy (rEa+): quantum 1 Wh, tenths, transition absorb."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient

from app import bill_check as bc
from app import energy_snapshots as es
from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

# Bench: LCD 6288.2 kWh → on-grid publish 6288000; residual 230.8 Wh → +231 Wh
ONGRID = "6288000"
OFFGRID = "6288231"  # 6288000 + 231


@pytest.fixture(autouse=True)
def _reset(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    mc.reset_for_tests()
    et.reset_for_tests()
    es.reset_for_tests()
    bc.reset_for_tests()
    sp.reset_fingerprint()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    et.reset_for_tests()
    es.reset_for_tests()
    bc.reset_for_tests()
    et.set_wall_time_for_tests(None)


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def _auth():
    return {"Authorization": "Bearer ci-dummy-token-not-a-secret"}


def test_quantize_follows_1wh():
    assert et.QUANTUM_WH == 1
    assert et.quantize_wh(6288231.0) == 6288231
    assert et.quantize_wh(6288231.4) == 6288231
    assert et.quantize_wh(6288231.6) == 6288232


def test_today_kwh_tenth_precision(client, monkeypatch):
    """+100 Wh moves today by 0.1 after fine_seen (not swallowed as absorb)."""
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", OFFGRID)  # absorb once
    assert et.fine_seen() is True
    et.set_wall_time_for_tests(lambda: t0 + 70)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 100))  # +100 Wh
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.status_code == 200, r.text
    assert r.json()["today_kwh"] == 0.1


def test_transition_absorb_once_within_5min(client, monkeypatch):
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    assert et.fine_seen() is False
    et.set_wall_time_for_tests(lambda: t0 + 30)  # within 5 min
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    assert et.fine_seen() is True
    st = et.get_state()
    assert st is not None
    assert st.partial is True
    assert st.start_wh == int(OFFGRID)  # raised by 231
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 0.0
    assert et._pending_count == 0


def test_transition_231_does_not_enter_confirm(client):
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    assert et._pending_wh is None
    assert et._pending_count == 0
    assert et.get_state().last_live_wh == int(OFFGRID)


def test_transition_absorb_persists_across_restart(client, monkeypatch, tmp_path):
    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 20)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    assert et.fine_seen() is True
    mc.save_state_now_sync()
    raw = json.loads(state.read_text())
    assert raw.get("schema_version") == 1
    assert raw.get("energy_day", {}).get("fine_seen") is True
    # Simulate restart
    mc.reset_for_tests()
    et.reset_for_tests()
    es.reset_for_tests()
    sp.reset_fingerprint()
    assert et.fine_seen() is False
    mc.load_state_at_boot()
    assert et.fine_seen() is True
    # Second off-grid step must not absorb again
    st = et.get_state()
    assert st is not None
    start_before = st.start_wh
    et.set_wall_time_for_tests(lambda: t0 + 40)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 50))
    assert et.get_state().start_wh == start_before
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.status_code == 200
    # +50 Wh after absorbed baseline → 0.1 kWh today (rounded)
    assert r.json()["today_kwh"] == 0.1


def test_transition_no_absorb_when_gap_gt_5min(client):
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 5 * 60 + 1)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    assert et.fine_seen() is True
    st = et.get_state()
    assert st.partial is True
    # no absorb: start still on-grid baseline
    assert st.start_wh == int(ONGRID)
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 0.2  # 231 Wh → 0.2 kWh tenths


def test_transition_no_retrigger_on_ongrid_fine_value(client):
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    start = et.get_state().start_wh
    # Fine value that lands on 1000 Wh grid
    et.set_wall_time_for_tests(lambda: t0 + 20)
    mc.inject_live_for_tests("energy_wh", "6289000")
    assert et.fine_seen() is True
    assert et.get_state().start_wh == start  # no re-arm / second absorb


def test_old_state_json_without_fine_seen(tmp_path, monkeypatch):
    """Absent fine_seen → false; on-grid history can still absorb once."""
    path = tmp_path / "state.json"
    now = time.time()
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": now,
                "leaves": {
                    "energy_wh": {"v": ONGRID, "t": now - 30},
                },
                "power_history": [],
                "events": [],
                "energy_day": {
                    "tz": "Europe/Lisbon",
                    "day": "2026-10-08",
                    "start_wh": int(ONGRID),
                    "start_t": now - 3600,
                    "partial": False,
                    "since": None,
                    "yesterday_start_wh": None,
                    "yesterday_partial": None,
                    "last_live_wh": int(ONGRID),
                    "last_live_t": now - 30,
                    "last_distinct_wh": int(ONGRID),
                    "last_distinct_t": now - 30,
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    mc.load_state_at_boot()
    assert et.fine_seen() is False
    assert "fine_seen" not in (et.export_for_persist() or {})


def test_bill_our_kwh_uses_wh_delta(tmp_path, monkeypatch, client):
    monkeypatch.setenv("MAGNETO_BILLS_PATH", str(tmp_path / "bills.json"))
    # Two snaps 100 Wh apart
    es.put_snap_for_tests("2026-09-01", 5_000_000, 1_700_000_000.0, False)
    es.put_snap_for_tests("2026-10-02", 5_000_100, 1_700_000_000.0 + 86400, False)
    (tmp_path / "bills.json").write_text(
        json.dumps(
            {
                "bills": [
                    {
                        "start": "2026-09-01",
                        "end": "2026-10-01",
                        "billed_kwh": 0,
                        "amount_due_eur": 0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    # Freeze "today" after end+1
    import app.bill_check as bill

    monkeypatch.setattr(bill, "_today_local", lambda: __import__("datetime").date(2026, 10, 3))
    r = client.get("/telemetry/mystique/energy/bill-check", headers=_auth())
    assert r.status_code == 200, r.text
    row = r.json()["bills"][0]
    assert row["our_kwh"] == 0.1


def test_openapi_version_079(client):
    r = client.get("/openapi.json", headers=_auth())
    assert r.json()["info"]["version"] == app.version


def test_kwh_tenths_half_up_matches_bill():
    """0.1 kWh rounding is Decimal ROUND_HALF_UP (not float round / banker's).

    Fails at 20c51bc where kwh_tenths used round(wh/1000, 1):
      150 Wh → 0.1 (float), 250 Wh → 0.2 (float/banker-ish).
    Half-up: 50→0.1, 150→0.2, 250→0.3. Same mode as bill_check our_kwh.
    """
    assert et.kwh_tenths(0) == 0.0
    assert et.kwh_tenths(49) == 0.0
    assert et.kwh_tenths(50) == 0.1  # exactly halfway → up
    assert et.kwh_tenths(100) == 0.1
    assert et.kwh_tenths(150) == 0.2
    assert et.kwh_tenths(231) == 0.2
    assert et.kwh_tenths(250) == 0.3
    assert et.kwh_tenths(300) == 0.3
    # bill path agreement on +100 Wh
    from decimal import Decimal, ROUND_HALF_UP
    bill = float(
        (Decimal(100) / Decimal(1000)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    )
    assert et.kwh_tenths(100) == bill == 0.1


def test_today_after_absorb_sequence_100_then_300(client):
    """Deterministic: absorb, +100 → 0.1, +300 from baseline → 0.3."""
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    assert et.get_state().start_wh == int(OFFGRID)
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.json()["today_kwh"] == 0.0
    et.set_wall_time_for_tests(lambda: t0 + 70)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 100))  # 6288331
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.json()["today_kwh"] == 0.1
    et.set_wall_time_for_tests(lambda: t0 + 130)
    mc.inject_live_for_tests("energy_wh", str(int(OFFGRID) + 300))  # 6288531
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.json()["today_kwh"] == 0.3


def test_today_plus_50_wh_after_absorb_half_up(client):
    """6288281 = absorb +50 Wh → 0.05 → 0.1 kWh (half-up)."""
    t0 = 1_700_000_000.0
    et.set_wall_time_for_tests(lambda: t0)
    mc.inject_live_for_tests("energy_wh", ONGRID)
    et.set_wall_time_for_tests(lambda: t0 + 10)
    mc.inject_live_for_tests("energy_wh", OFFGRID)
    et.set_wall_time_for_tests(lambda: t0 + 40)
    mc.inject_live_for_tests("energy_wh", "6288281")
    r = client.get("/telemetry/mystique/energy/today", headers=_auth())
    assert r.status_code == 200
    assert r.json()["today_kwh"] == 0.1


def test_jump_gate_keeps_1000wh_slack():
    """SLACK_WH stays 1000; QUANTUM_WH is wire rounding only."""
    assert et.QUANTUM_WH == 1
    assert et.SLACK_WH == 1000
    # 1000 Wh in a 15 min window at 5 kW: energy term = 1250 Wh; +slack always ok
    assert et._plausible(1000, 10.0, 5.0) is True
    # Without slack, 1000 Wh in 10 s at 5 kW would fail (cap ≈ 13.9+1)
    # With slack: allowed = 13.9+1000 → ok for a single kWh tick after short gap
    assert et._plausible(1000, 10.0, 5.0) is True


@pytest.mark.parametrize("load_w", [200, 3000])
def test_coarse_fallback_after_fine_does_not_wipe_today(load_w):
    """After fine 6288731, coarse floor 6288000 must not re-baseline today.

    Exact Benje sequence: absorb, fine to 6288731 (today 8.5), then 1 h of
    coarse floor ticks at load_w, then fine returns. today must stay ≥ 8.5 and
    must not drop to 0.0. Coarse ABOVE last (6289000) still accepted.
    Fails at 48aea10 (~20 min re-baseline → today 0.0, phantom +0.9).
    """
    t0 = _lisbon(2026, 10, 9, 0, 2)
    clock = {"t": t0}

    def now():
        return clock["t"]

    et.set_wall_time_for_tests(now)
    et.on_live_energy(6280000.0, when=clock["t"])
    clock["t"] = _lisbon(2026, 10, 9, 12)
    et.on_live_energy(6288000.0, when=clock["t"])
    clock["t"] = _lisbon(2026, 10, 9, 12, 0, 10)
    et.on_live_energy(6288231.0, when=clock["t"])
    clock["t"] = _lisbon(2026, 10, 9, 13)
    et.on_live_energy(6288731.0, when=clock["t"])
    before = et.snapshot_today(6288731.0)["today_kwh"]
    assert before == 8.5, before
    start_before = et.get_state().start_wh
    true = 6288731.0
    saw_floor = False
    for _ in range(6 * 60):  # 1 h @ 10 s
        clock["t"] += 10
        true += load_w * 10 / 3600.0
        coarse = int(true // 1000) * 1000
        if coarse == 6288000:
            saw_floor = True
        et.on_live_energy(float(coarse), when=clock["t"])
        body = et.snapshot_today(float(et.get_state().last_live_wh))
        assert body["today_kwh"] >= 8.5, (
            f"wiped today={body['today_kwh']} start={et.get_state().start_wh}"
        )
        assert et.get_state().start_wh == start_before
        # Must never re-baseline onto the coarse floor
        assert et.get_state().start_wh != 6288000
        assert et.get_state().last_distinct_wh >= 6288731
    assert saw_floor or load_w >= 3000  # 200 W stays on floor; 3 kW climbs
    # fine returns
    clock["t"] += 10
    true += load_w * 10 / 3600.0
    et.on_live_energy(float(int(true)), when=clock["t"])
    after = et.snapshot_today(float(et.get_state().last_live_wh))["today_kwh"]
    assert after >= 8.5, after
    assert et.get_state().start_wh == start_before
    # Coarse ABOVE last still accepted (6289000 after a finer last)
    # Reset distinct down via a fresh fine below 6289000 then jump coarse up —
    # use current last; if already ≥6289000 from 3 kW climb, publish 6290000.
    last = int(et.get_state().last_distinct_wh)
    above = ((last // 1000) + 1) * 1000
    clock["t"] += 60
    assert et.on_live_energy(float(above), when=clock["t"]) is True
    assert et.get_state().last_distinct_wh == above
    assert et.get_state().start_wh == start_before


def test_first_fine_day_open_marks_yesterday_partial_no_step_in_yesterday():
    """First fine as first reading after midnight (carry ≤5 min): absorb today=0,
    yesterday stays 8.0 and is marked partial (step must not land in yesterday).
    """
    clock = {"t": _lisbon(2026, 10, 9, 0, 1)}

    def now():
        return clock["t"]

    et.set_wall_time_for_tests(now)
    et.on_live_energy(6280000.0, when=clock["t"])
    clock["t"] = _lisbon(2026, 10, 9, 23, 58)
    et.on_live_energy(6288000.0, when=clock["t"])
    clock["t"] = _lisbon(2026, 10, 10, 0, 0, 30)
    et.on_live_energy(6288231.0, when=clock["t"])
    body = et.snapshot_today(6288231.0)
    assert body["today_kwh"] == 0.0, body
    assert body["yesterday_kwh"] == 8.0, body
    assert body["yesterday_partial"] is True, body
    assert et.get_state().yesterday_partial is True


def test_snapshot_midnight_ignores_coarse_floor_after_fine(tmp_path, monkeypatch):
    """After fine last, coarse floor must not poison midnight carry into bill snaps.

    First live >15 min after midnight uses pre-midnight last_live when in the
    carry window; that last_live must stay at the finer value, not 6288000.
    """
    from app import energy_snapshots as es

    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    es.reset_for_tests()
    t_eve = _lisbon(2026, 10, 9, 23, 50)
    assert es.on_live_energy(6288731.0, when=t_eve) is True
    assert es.on_live_energy(6288000.0, when=t_eve + 60) is False
    assert es._last_live_wh == 6288731
    # First live of Oct 10 after the 15 min post-midnight window → carry path
    t_late = _lisbon(2026, 10, 10, 0, 20, 0)
    created = es.on_live_energy(6288900.0, when=t_late)
    assert created is True
    snap = es.get_snap("2026-10-10")
    assert snap is not None
    assert snap.wh == 6288731, snap  # not coarse 6288000


def _lisbon(y, m, d, hh=0, mm=0, ss=0):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    return datetime(y, m, d, hh, mm, ss, tzinfo=ZoneInfo("Europe/Lisbon")).timestamp()


def test_snapshot_today_ignores_coarse_leaf_cache():
    """GET /today passes mqtt leaf cache; coarse floor must not under-report."""
    t0 = _lisbon(2026, 10, 9, 12)
    et.set_wall_time_for_tests(lambda: t0)
    et.on_live_energy(6288000.0, when=t0)
    et.on_live_energy(6288231.0, when=t0 + 10)
    et.on_live_energy(6288731.0, when=t0 + 70)
    assert et.snapshot_today(6288731.0)["today_kwh"] == 0.5
    # Leaf cache shows coarse floor (as mqtt ingest would)
    body = et.snapshot_today(6288000.0)
    assert body["today_kwh"] == 0.5, body
