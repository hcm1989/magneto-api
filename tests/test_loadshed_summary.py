"""v0.100 load-shed DRY-RUN daily summary (GET /loadshed/dryrun/summary) — behavioural.

Uses only surfaces that exist on main (ls_sim driver, routes, build/apply/save/load state),
so on main every test fails on behaviour (404 route / missing state key), never ImportError.
"""
from __future__ import annotations

import asyncio
import json
import types
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

from app import main as api
from app import mqtt_cache as mc
from app import state_persist as sp
from ls_sim import AUTH, Sim, entry, flat, ls_events, states

LIS = ZoneInfo("Europe/Lisbon")
HIGH = 3300.0
LOW = 2000.0
URL = "/loadshed/dryrun/summary"
REASONS = ["no_table", "link_down", "sabretooth_offline", "mode_manual", "mode_unknown",
           "power_stale", "flap_cap"]


def run(coro):
    return asyncio.run(coro)


def lis(*a) -> float:
    return datetime(*a, tzinfo=LIS).timestamp()


def _sum():
    r = TestClient(api.app).get(URL, headers=AUTH)
    assert r.status_code == 200, (r.status_code, r.text[:200])
    return r.json()


def _today(b=None):
    b = b or _sum()
    return next(d for d in b["days"] if d["today"])


def _yday(b=None):
    b = b or _sum()
    return next(d for d in b["days"] if not d["today"])


def _held(d):
    return {k: v for k, v in d["held_s"].items() if v}


# --- route ---------------------------------------------------------------------------

def test_route_auth_get_only_and_shape(monkeypatch, tmp_path):
    Sim(monkeypatch, tmp_path)
    c = TestClient(api.app)
    assert c.get(URL).status_code == 401
    assert c.get(URL, headers={"Authorization": "Bearer nope"}).status_code == 401
    for m in ("post", "put", "delete", "patch"):
        assert getattr(c, m)(URL, headers=AUTH).status_code == 405
    b = _sum()
    assert set(b) == {"tz", "mode", "dryrun", "days", "last_would_shed", "since_boot_partial",
                       "now", "now_t", "today_elapsed_s"}
    assert b["tz"] == "Europe/Lisbon" and b["mode"] == "dryrun" and b["dryrun"] is True
    assert [d["today"] for d in b["days"]] == [True, False]
    d = b["days"][0]
    assert set(d) == {"day", "today", "day_s", "covered_s", "would_shed", "would_restore",
                      "held_s", "last_would_shed"}
    assert list(d["held_s"]) == REASONS
    assert d["would_shed"] == {"total": 0, "by_k": {}} and d["last_would_shed"] is None
    paths = c.get("/openapi.json", headers=AUTH).json()["paths"]
    assert set(paths[URL]) == {"get"}


def test_bad_zone_is_503(monkeypatch, tmp_path):
    Sim(monkeypatch, tmp_path)
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = TestClient(api.app).get(URL, headers=AUTH)
    assert r.status_code == 503 and r.json()["detail"] == "timezone unavailable"


# --- /loadshed/dryrun stays byte-identical -------------------------------------------

def test_dryrun_body_byte_identical(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    c = TestClient(api.app)
    s.sabre()
    run(s.idle(10))
    assert c.get("/loadshed/dryrun", headers=AUTH).content == (
        b'{"mode":"dryrun","config_error":null,"table_n":3,"gate":"power_stale","raised":false,'
        b'"by":null,"value":null,"would_shed":[],"sheds_last_hour":0,"dryrun":true}')
    run(s.feed(flat([(14, 3300.4)])))
    assert c.get("/loadshed/dryrun", headers=AUTH).content == (
        b'{"mode":"dryrun","config_error":null,"table_n":3,"gate":"ok","raised":true,'
        b'"by":"W","value":3300.4,"would_shed":["k3"],"sheds_last_hour":1,"dryrun":true}')
    mc.reset_for_tests()
    monkeypatch.delenv("MAGNETO_LOADSHED")
    assert c.get("/loadshed/dryrun", headers=AUTH).content == (
        b'{"mode":"off","config_error":null,"table_n":0,"gate":"off","raised":false,'
        b'"by":null,"value":null,"would_shed":[],"sheds_last_hour":0,"dryrun":true}')


# --- counts --------------------------------------------------------------------------

def _peak(s):
    s.sabre()
    run(s.feed(flat([(60, HIGH), (600, LOW)])))


def test_counts_per_k_and_last_would_shed_summer_offset(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 14, 18, 0, 0))
    _peak(s)
    sheds = [e for e in ls_events() if e["state"] == "would_shed"]
    d = _today()
    assert d["day"] == "2026-10-14"
    assert d["would_shed"] == {"total": 3, "by_k": {"k3": 1, "k5": 1, "k7": 1}}
    assert d["would_restore"] == {"total": 3, "by_k": {"k3": 1, "k5": 1, "k7": 1}}
    lw = _sum()["last_would_shed"]
    assert lw["k"] == "k7" and lw["t"] == sheds[-1]["t"] and lw["w"] == sheds[-1]["w"]
    assert lw["at"].startswith("2026-10-14T18:") and lw["at"].endswith("+01:00")
    assert d["last_would_shed"] == lw


def test_last_would_shed_winter_offset(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, wall0=lis(2026, 12, 3, 19, 0, 0))
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))
    lw = _sum()["last_would_shed"]
    assert lw["k"] == "k3" and lw["at"].startswith("2026-12-03T19:00:1") and lw["at"].endswith("+00:00")


def test_counts_never_from_held_or_ready_events(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(mode="manual")
    run(s.idle(30))
    s.sabre()
    run(s.feed(flat([(12, LOW)])))
    assert ("held", "mode_manual") in states() and ("ready", None) in states()
    d = _today()
    assert d["would_shed"]["total"] == 0 and d["would_restore"]["total"] == 0


# --- held seconds per reason ---------------------------------------------------------

@pytest.mark.parametrize(
    "setup,reason",
    [
        (lambda s: s.sabre(mode="manual"), "mode_manual"),
        (lambda s: s.sabre(mode="both_on"), "mode_unknown"),
        (lambda s: s.sabre(status="offline"), "sabretooth_offline"),
        (lambda s: (s.sabre(), s.link(False)), "link_down"),
        (lambda s: s.sabre(), "power_stale"),  # no power_w at all -> stale
    ],
)
def test_held_seconds_per_gate_reason(monkeypatch, tmp_path, setup, reason):
    s = Sim(monkeypatch, tmp_path)
    setup(s)
    run(s.idle(120))  # ticks at 5..120 s; first tick books nothing -> 115 s
    d = _today()
    assert _held(d) == {reason: 115}, d["held_s"]
    assert d["covered_s"] == 115


def test_held_no_table(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, entries=[])
    s.sabre()
    run(s.idle(60))
    assert _held(_today()) == {"no_table": 55}


def test_held_flap_cap_counted_though_gate_ok(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    spec = []
    for _ in range(20):
        spec += [(50, HIGH), (200, LOW)]
    run(s.feed(flat(spec)))
    assert ("held", "flap_cap") in states()
    d = _today()
    assert d["held_s"]["flap_cap"] > 0
    assert set(_held(d)) <= {"flap_cap", "power_stale"}


def test_ready_and_shedding_are_not_held(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(200, LOW)])))
    d = _today()
    assert _held(d) == {} and d["covered_s"] >= 190


def test_reason_change_books_to_previous_reason(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(mode="manual")
    run(s.idle(60))
    s.sabre(status="offline")
    run(s.idle(30))
    assert _held(_today()) == {"mode_manual": 60, "sabretooth_offline": 25}


def test_dt_cap_on_stalled_loop(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(mode="manual")
    run(s.idle(10))  # 5 s booked
    s.t += 60.0  # loop stalled 60 s (mono and wall move together)
    run(s.tick())
    d = _today()
    assert d["held_s"]["mode_manual"] == 15 and d["covered_s"] == 15


def test_off_books_nothing_and_reports_off(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, mode=None)
    s.sabre(mode="manual")
    run(s.idle(120))
    b = _sum()
    assert b["mode"] == "off"
    assert _held(_today(b)) == {} and _today(b)["covered_s"] == 0


def test_off_gap_not_booked_after_dryrun_resumes(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(mode="manual")
    run(s.idle(20))  # 15
    monkeypatch.setenv("MAGNETO_LOADSHED", "off")
    run(s.idle(100))
    monkeypatch.setenv("MAGNETO_LOADSHED", "dryrun")
    run(s.idle(20))  # first tick after resume books nothing -> +15
    assert _held(_today()) == {"mode_manual": 30}


# --- midnight / DST / rollover / clock jumps -----------------------------------------

def test_midnight_split(monkeypatch, tmp_path):
    mid = lis(2026, 10, 16, 0, 0, 0)
    s = Sim(monkeypatch, tmp_path, wall0=mid - 48.0)  # ticks at mid-3 and mid+2 -> 3 s / 2 s split
    s.sabre(mode="manual")
    run(s.idle(100))
    b = _sum()
    t, y = _today(b), _yday(b)
    assert (t["day"], y["day"]) == ("2026-10-16", "2026-10-15")
    assert y["held_s"]["mode_manual"] + t["held_s"]["mode_manual"] == 95
    assert (y["held_s"]["mode_manual"], t["held_s"]["mode_manual"]) == (43, 52)
    assert (y["covered_s"], t["covered_s"]) == (43, 52)


@pytest.mark.parametrize("day,prev,day_s,prev_s", [
    ((2026, 10, 25), "2026-10-24", 90000, 86400),
    ((2026, 10, 26), "2026-10-25", 86400, 90000),
    ((2027, 3, 28), "2027-03-27", 82800, 86400),
    ((2027, 3, 29), "2027-03-28", 86400, 82800),
])
def test_dst_day_lengths_and_keys(monkeypatch, tmp_path, day, prev, day_s, prev_s):
    s = Sim(monkeypatch, tmp_path, wall0=lis(*day, 12, 0, 0))
    s.sabre(mode="manual")
    run(s.idle(30))
    b = _sum()
    assert (_today(b)["day"], _today(b)["day_s"]) == ("%04d-%02d-%02d" % day, day_s)
    assert (_yday(b)["day"], _yday(b)["day_s"]) == (prev, prev_s)


def test_midnight_split_on_25h_day(monkeypatch, tmp_path):
    mid = lis(2026, 10, 26, 0, 0, 0)  # end of the 25 h day
    s = Sim(monkeypatch, tmp_path, wall0=mid - 48.0)
    s.sabre(mode="manual")
    run(s.idle(100))
    b = _sum()
    assert _yday(b)["day"] == "2026-10-25" and _yday(b)["day_s"] == 90000
    assert _yday(b)["held_s"]["mode_manual"] + _today(b)["held_s"]["mode_manual"] == 95


def test_rollover_keeps_only_today_and_yesterday(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 14, 18, 0, 0))
    _peak(s)
    s.wall0 += 86400.0  # next day (read path only: lazy rollover re-keys, no tick)
    b = _sum()
    assert _yday(b)["day"] == "2026-10-14" and _yday(b)["would_shed"]["total"] == 3
    assert _today(b)["would_shed"]["total"] == 0
    s.wall0 += 86400.0
    b = _sum()
    assert all(d["would_shed"]["total"] == 0 for d in b["days"])


def test_wall_jump_resets_and_flags_partial(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(mode="manual")
    run(s.idle(30))
    assert _sum()["since_boot_partial"] is False
    s.wall_offset += 7200.0
    run(s.idle(10))
    b = _sum()
    assert b["since_boot_partial"] is True
    assert _today(b)["held_s"]["mode_manual"] == 5  # only after the jump


def test_small_wall_drift_keeps_counting(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(mode="manual")
    run(s.idle(30))
    s.wall_offset += 30.0  # NTP slew within 60 s
    run(s.idle(10))
    b = _sum()
    assert b["since_boot_partial"] is False and _today(b)["held_s"]["mode_manual"] == 35


# --- persistence -----------------------------------------------------------------------

def _persist_env(monkeypatch, tmp_path, s):
    path = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    monkeypatch.setattr(sp, "time", types.SimpleNamespace(time=mc.time.time, monotonic=mc.time.monotonic))
    sp.reset_fingerprint()
    return path


def test_restart_keeps_counts_via_state_json(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 14, 18, 0, 0))
    path = _persist_env(monkeypatch, tmp_path, s)
    _peak(s)
    s.sabre(mode="manual")
    run(s.idle(60))
    before = _sum()
    assert mc.save_state_now_sync() is True
    saved = json.loads(path.read_text())
    assert saved["schema_version"] == 1 and "loadshed_summary" in saved
    assert "shed_at" not in json.dumps(saved)  # engine itself still never persisted
    mc.reset_for_tests()  # process restart
    mc._link_down_since = None
    assert _today()["would_shed"]["total"] == 0
    s.t += 300.0  # 5 min downtime
    mc.load_state_at_boot()
    after = _sum()
    assert after["days"] == before["days"] and after["last_would_shed"] == before["last_would_shed"]
    s.sabre(mode="manual")
    run(s.idle(20))  # first tick after boot books nothing; downtime never booked
    assert _today()["held_s"]["mode_manual"] == before["days"][0]["held_s"]["mode_manual"] + 15


def _good_section():
    return {"tz": "Europe/Lisbon", "days": {"2026-10-14": {
        "covered_s": 100.0,
        "would_shed": {"total": 2, "by_k": {"k3": 2}},
        "would_restore": {"total": 1, "by_k": {"k3": 1}},
        "held_s": {"mode_manual": 40.0},
        "last_would_shed": {"k": "k3", "t": lis(2026, 10, 14, 17, 0, 0), "w": 3300.0}}}}


def test_import_good_section(monkeypatch, tmp_path):
    Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 14, 18, 0, 0))
    mc.apply_state_payload({"loadshed_summary": _good_section()})
    d = _today()
    assert d["would_shed"] == {"total": 2, "by_k": {"k3": 2}} and d["held_s"]["mode_manual"] == 40
    assert d["last_would_shed"]["at"] == "2026-10-14T17:00:00+01:00"


def _mut(fn):
    sec = _good_section()
    fn(sec, sec["days"]["2026-10-14"])
    return sec


@pytest.mark.parametrize("bad", [
    "junk",
    _mut(lambda s, d: s.update(tz="Europe/Paris")),
    _mut(lambda s, d: (d["would_shed"]["by_k"].update(kb=1), d["would_shed"].update(total=3))),
    _mut(lambda s, d: d["would_shed"].update(total=5)),
    _mut(lambda s, d: d["held_s"].update(mode_manual=90000.0)),
    _mut(lambda s, d: d["held_s"].update(bogus=1.0)),
    _mut(lambda s, d: d.update(covered_s=-1)),
    _mut(lambda s, d: d.update(covered_s=float("nan"))),
    _mut(lambda s, d: d["last_would_shed"].update(t=lis(2026, 10, 13, 17, 0, 0))),
    _mut(lambda s, d: s["days"].update({"not-a-day": {}})),
])
def test_corrupt_section_dropped_never_raises(monkeypatch, tmp_path, bad):
    Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 14, 18, 0, 0))
    mc.apply_state_payload({"loadshed_summary": bad})
    d = _today()
    assert d["would_shed"]["total"] == 0 and d["held_s"]["mode_manual"] == 0


def test_stale_days_in_section_are_rolled_over(monkeypatch, tmp_path):
    Sim(monkeypatch, tmp_path, wall0=lis(2026, 10, 16, 18, 0, 0))  # two days later
    mc.apply_state_payload({"loadshed_summary": _good_section()})
    assert all(d["would_shed"]["total"] == 0 for d in _sum()["days"])


def test_corrupt_state_file_starts_empty(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    path = _persist_env(monkeypatch, tmp_path, s)
    path.write_text("{not json")
    mc.load_state_at_boot()
    assert _today()["would_shed"]["total"] == 0


def test_no_state_path_memory_only(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    _peak(s)
    assert "loadshed_summary" in mc.build_state_payload()
    mc.reset_for_tests()
    assert _today()["would_shed"]["total"] == 0
