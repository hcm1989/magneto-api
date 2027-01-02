"""v1.02 server time in GET /loadshed/dryrun/summary (now, now_t, today_elapsed_s) — behavioural.

Uses only surfaces that exist on main (ls_sim driver, routes), so on main every test fails on
behaviour (missing keys / version), never ImportError. Existing keys stay byte-identical:
GOLDEN was recorded from magneto-api 3b58c7a for the scenario in _golden_scenario().
"""
from __future__ import annotations

from pathlib import Path

import json
import types

import pytest
from fastapi.testclient import TestClient

from app import main as api
from app import mqtt_cache as mc
from ls_sim import AUTH, Sim, flat
from test_loadshed_summary import HIGH, LOW, URL, _sum, _today, lis, run

OLD = ["tz", "mode", "dryrun", "days", "last_would_shed", "since_boot_partial"]
NEW = ["now", "now_t", "today_elapsed_s"]
GOLDEN = b'{"tz":"Europe/Lisbon","mode":"dryrun","dryrun":true,"days":[{"day":"2026-10-16","today":true,"day_s":86400,"covered_s":89,"would_shed":{"total":0,"by_k":{}},"would_restore":{"total":0,"by_k":{}},"held_s":{"no_table":0,"link_down":0,"sabretooth_offline":0,"mode_manual":25,"mode_unknown":0,"power_stale":0,"flap_cap":0},"last_would_shed":null},{"day":"2026-10-15","today":false,"day_s":86400,"covered_s":595,"would_shed":{"total":3,"by_k":{"k3":1,"k5":1,"k7":1}},"would_restore":{"total":3,"by_k":{"k3":1,"k5":1,"k7":1}},"held_s":{"no_table":0,"link_down":0,"sabretooth_offline":0,"mode_manual":0,"mode_unknown":0,"power_stale":0,"flap_cap":0},"last_would_shed":{"k":"k7","t":1792104640.0,"at":"2026-10-15T23:50:40+01:00","w":3300.0}}],"last_would_shed":{"k":"k7","t":1792104640.0,"at":"2026-10-15T23:50:40+01:00","w":3300.0},"since_boot_partial":false}'


def _golden_scenario(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 15, 23, 50, 0))
    s.sabre()
    run(s.feed(flat([(60, HIGH), (600, LOW)])))
    s.sabre(mode="manual")
    run(s.idle(30))
    return s


# T1 — key order + existing keys byte-identical to 3b58c7a
def test_t1_key_order_and_golden_bytes(monkeypatch, tmp_path):
    s = _golden_scenario(monkeypatch, tmp_path)
    r = TestClient(api.app).get(URL, headers=AUTH)
    b = r.json()
    assert list(b) == OLD + NEW
    assert json.dumps({k: b[k] for k in OLD}, separators=(",", ":")).encode() == GOLDEN
    assert r.content.startswith(GOLDEN[:-1] + b',"now":"')
    wall = mc.time.time()
    assert b["now_t"] == wall and b["now"] == "2026-10-16T00:01:29+01:00"
    assert b["today_elapsed_s"] == 89


# T2 — /loadshed/dryrun unchanged (no new keys) while the summary gains them
def test_t2_dryrun_unchanged_summary_gains_keys(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.idle(10))
    c = TestClient(api.app)
    assert c.get("/loadshed/dryrun", headers=AUTH).content == (
        b'{"mode":"dryrun","config_error":null,"table_n":3,"gate":"power_stale","raised":false,'
        b'"by":null,"value":null,"would_shed":[],"sheds_last_hour":0,"dryrun":true}')
    assert all(k in _sum() for k in NEW)


def _stepping(monkeypatch, first, then):
    calls = []
    def t():
        calls.append(1)
        return first if len(calls) == 1 else then
    monkeypatch.setattr(mc, "time", types.SimpleNamespace(time=t, monotonic=mc.time.monotonic, sleep=mc.time.sleep))
    return calls


# T3 — one clock read per response: day key, now and elapsed agree across midnight; round()
def test_t3_single_read_consistency_across_midnight(monkeypatch, tmp_path):
    mid = lis(2026, 10, 16, 0, 0, 0)
    s = Sim(monkeypatch, tmp_path, wall0=mid - 40.0)
    s.sabre(mode="manual")
    run(s.idle(30))
    _stepping(monkeypatch, mid - 0.6, mid + 0.6)
    b = _sum()
    d = b["days"][0]
    assert d["day"] == "2026-10-15" and b["now"][:10] == d["day"]
    assert b["now_t"] == mid - 0.6
    assert 0 <= b["today_elapsed_s"] < d["day_s"] and b["today_elapsed_s"] == 86399


def test_t3b_round_not_floor(monkeypatch, tmp_path):
    mid = lis(2026, 10, 16, 0, 0, 0)
    s = Sim(monkeypatch, tmp_path, wall0=mid + 3600.6 - 30.0)
    s.sabre(mode="manual")
    run(s.idle(30))
    assert _sum()["today_elapsed_s"] == 3601


def _at(monkeypatch, tmp_path, wall):
    s = Sim(monkeypatch, tmp_path, wall0=wall - 10.0)
    s.sabre(mode="manual")
    run(s.idle(10))
    return _sum()


# T4 — 25 h day (2026-10-25): the repeated hour counts twice; offset changes in now
@pytest.mark.parametrize("off,now,el", [
    (5400, "2026-10-25T01:30:00+01:00", 5400),
    (9000, "2026-10-25T01:30:00+00:00", 9000),
    (89999, "2026-10-25T23:59:59+00:00", 89999),
])
def test_t4_25h_day(monkeypatch, tmp_path, off, now, el):
    b = _at(monkeypatch, tmp_path, lis(2026, 10, 25, 0, 0, 0) + off)
    assert (b["now"], b["today_elapsed_s"], _today(b)["day_s"]) == (now, el, 90000)


# T5 — 23 h day (2027-03-28): the skipped hour adds nothing
@pytest.mark.parametrize("off,now,el", [
    (3599, "2027-03-28T00:59:59+00:00", 3599),
    (3600, "2027-03-28T02:00:00+01:00", 3600),
    (5400, "2027-03-28T02:30:00+01:00", 5400),
    (82799, "2027-03-28T23:59:59+01:00", 82799),
])
def test_t5_23h_day(monkeypatch, tmp_path, off, now, el):
    b = _at(monkeypatch, tmp_path, lis(2027, 3, 28, 0, 0, 0) + off)
    assert (b["now"], b["today_elapsed_s"], _today(b)["day_s"]) == (now, el, 82800)


# T6 — wall jump: raw values (no clamp) before the next tick, then since_boot_partial
def test_t6_jump_raw_values_then_partial(monkeypatch, tmp_path):
    mid = lis(2026, 10, 16, 0, 0, 0)
    s = Sim(monkeypatch, tmp_path, wall0=mid + 60.0)
    s.sabre(mode="manual")
    run(s.idle(30))
    s.wall_offset -= 80.0
    b = _sum()
    assert b["today_elapsed_s"] == 10 and b["now"] == "2026-10-16T00:00:10+01:00"
    assert _today(b)["covered_s"] == 25 > b["today_elapsed_s"]  # not clamped
    assert b["since_boot_partial"] is False
    run(s.idle(5))
    b = _sum()
    assert b["since_boot_partial"] is True and b["today_elapsed_s"] == 15


# T7 — now_t pairs with last_would_shed.t
def test_t7_now_t_minus_last_would_shed(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 14, 18, 0, 0))
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))
    lw_t = _sum()["last_would_shed"]["t"]
    run(s.idle(120))
    b = _sum()
    assert b["last_would_shed"]["t"] == lw_t
    assert b["now_t"] - lw_t == pytest.approx(mc.time.time() - lw_t) and b["now_t"] - lw_t > 120


# T8 — bad zone: 503 and no new keys; good zone has them
def test_t8_503_has_no_new_keys(monkeypatch, tmp_path):
    Sim(monkeypatch, tmp_path)
    assert all(k in _sum() for k in NEW)
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = TestClient(api.app).get(URL, headers=AUTH)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}


# T9 — served version
def test_t9_version_0_101_0():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    assert TestClient(api.app).get("/openapi.json", headers=AUTH).json()["info"]["version"] == api.app.version
