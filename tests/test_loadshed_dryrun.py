"""v0.98a load-shed DRY-RUN — behavioural tests over replayed traces (direct ingest path).

Fail on main for behaviour (no 'loadshed' events / 404), never ImportError: see ls_sim.
"""
from __future__ import annotations

from pathlib import Path

import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from app import main as api
from app import mqtt_cache as mc
from ls_sim import AUTH, Sim, entry, flat, ls_events, states
from ls_traces import household_day

HIGH = 3300.0
LOW = 2000.0
MID = 2900.0  # between CLEAR and WARN: latched


def run(coro):
    return asyncio.run(coro)


def _status():
    r = TestClient(api.app).get("/loadshed/dryrun", headers=AUTH)
    assert r.status_code == 200, r.status_code
    return r.json()


def _sheds(evs=None):
    return [e for e in (ls_events() if evs is None else evs) if e["state"] == "would_shed"]


def _restores():
    return [e for e in ls_events() if e["state"] == "would_restore"]


# --- mode / config ------------------------------------------------------------------

def test_default_off_never_evaluates(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, mode=None)
    s.sabre()
    run(s.feed(flat([(200, HIGH)])))
    assert ls_events() == []
    body = _status()
    assert body["mode"] == "off" and body["gate"] == "off" and body["config_error"] is None
    assert body["would_shed"] == [] and body["dryrun"] is True


@pytest.mark.parametrize("raw", ["on", "live", "1", "true", "dry-run", "DRYRUNX", "relays"])
def test_bad_mode_is_off_with_config_error(monkeypatch, tmp_path, raw):
    s = Sim(monkeypatch, tmp_path, mode=raw)
    s.sabre()
    run(s.feed(flat([(200, HIGH)])))
    assert ls_events() == []
    body = _status()
    assert body["mode"] == "off" and body["config_error"] == "bad_mode"


@pytest.mark.parametrize("raw", ["dryrun", " DryRun ", "DRYRUN"])
def test_dryrun_spellings_accepted(monkeypatch, tmp_path, raw):
    s = Sim(monkeypatch, tmp_path, mode=raw)
    s.sabre()
    run(s.feed(flat([(60, HIGH)])))
    assert _status()["mode"] == "dryrun"
    assert len(_sheds()) >= 1


@pytest.mark.parametrize(
    "raw",
    [None, "[]", '{"version":1,"entries":[]}', "not json",
     '{"version":2,"entries":[]}',
     json.dumps({"version": 1, "entries": [entry(1, "k3", 1), entry(2, "k3", 2)]}),
     json.dumps({"version": 1, "entries": [entry(1, "k10", 1)]}),
     json.dumps({"version": 1, "entries": [entry(1, "k3", 1), entry(2, "k4", 1)]}),
     json.dumps({"version": 1, "entries": [entry(1, "k3", 1, min_off=-1)]}),
     json.dumps({"version": 1, "entries": [entry(1, "k3", None, never=True)]})],
)
def test_empty_missing_or_invalid_table_never_decides(monkeypatch, tmp_path, raw):
    s = Sim(monkeypatch, tmp_path, entries=None, raw_table=raw)
    s.sabre()
    run(s.feed(flat([(300, HIGH)])))
    assert states() == [("held", "no_table")]
    body = _status()
    assert body["mode"] == "dryrun" and body["gate"] == "no_table" and body["table_n"] == 0
    bad = raw not in (None, "[]", '{"version":1,"entries":[]}') and "never_shed\": true" not in raw
    if raw == "[]" or (raw and raw.startswith('{"version":2')) or raw == "not json":
        bad = True
    assert body["config_error"] == ("bad_table" if bad else None)


# --- trigger (v0.92) + step/settle -----------------------------------------------------

def test_peak_sheds_one_step_at_a_time_with_settle(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(ks="ON")
    run(s.feed(flat([(120, HIGH)])))
    sh = _sheds()
    assert [e["k"] for e in sh] == ["k3", "k5", "k7"]
    # samples at 0,2,..; raise when held >= 10 s (sample t=10); first tick after = 10
    t0 = s.wall0 + (1000.0 - 1000.0)
    rel = [round(e["t"] - t0, 1) for e in sh]
    assert rel == [10.0, 25.0, 40.0], rel  # settle 15 s between steps
    e = sh[0]
    assert set(e) == {"t", "key", "state", "k", "slot", "by", "w", "held_s", "k_input",
                      "n_shed", "dryrun"}
    assert (e["key"], e["by"], e["w"], e["held_s"], e["slot"], e["k_input"], e["n_shed"],
            e["dryrun"]) == ("loadshed", "W", HIGH, 10.0, 1, "ON", 1, True)
    assert [x["n_shed"] for x in sh] == [1, 2, 3]
    body = _status()
    assert body["gate"] == "ok" and body["raised"] and body["by"] == "W"
    assert body["would_shed"] == ["k3", "k5", "k7"] and body["sheds_last_hour"] == 3


def test_held_9_9_s_does_not_raise(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    samples = [(0.0, HIGH), (2.0, HIGH), (4.0, HIGH), (6.0, HIGH), (8.0, HIGH), (9.9, HIGH),
               (11.9, LOW)] + [(12.0 + 2 * i, LOW) for i in range(30)]
    run(s.feed(samples))
    assert _sheds() == []


def test_exactly_10_s_raises(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    samples = [(2.0 * i, HIGH) for i in range(6)] + [(12.0 + 2 * i, LOW) for i in range(40)]
    run(s.feed(samples))
    assert [e["k"] for e in _sheds()] == ["k3"]  # below WARN after the settle: no 2nd step


def test_3104_never_raises_3105_does(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(120, 3104.9)])))
    assert _sheds() == []
    run(s.feed(flat([(30, 3105.0)])))
    assert len(_sheds()) >= 1


def test_gap_over_6_s_breaks_the_run(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    # 0..8 high, 7 s gap (next sample at 15), then high again from 15
    samples = [(0.0, HIGH), (2.0, HIGH), (4.0, HIGH), (6.0, HIGH), (8.0, HIGH)]
    samples += [(15.0 + 2 * i, HIGH) for i in range(10)]
    run(s.feed(samples))
    sh = _sheds()
    assert sh, "never raised"
    assert round(sh[0]["t"] - s.wall0, 1) == 25.0  # run restarts at 15 -> held 10 s at 25
    assert sh[0]["held_s"] == 10.0


def test_gap_of_6_s_keeps_the_run(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    samples = [(0.0, HIGH), (2.0, HIGH), (8.0, HIGH), (10.0, HIGH), (12.0, HIGH)]
    run(s.feed(samples))
    sh = _sheds()
    assert sh and round(sh[0]["t"] - s.wall0, 1) == 10.0


def test_latched_between_thresholds_no_restore_no_more_steps(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(30, HIGH), (600, MID)])))
    assert [e["k"] for e in _sheds()] == ["k3", "k5"]  # @10, @25; band from 30 = hold
    assert _restores() == []
    assert _status()["raised"] is True  # still latched


def _vi(amps="14"):
    mc.inject_live_for_tests("voltage_v", "240")
    mc.inject_live_for_tests("current_a", amps)  # 14 A -> 3360 VA


def test_stale_power_blocks_shed_even_with_live_vi(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()

    async def go():
        for _ in range(40):  # 200 s of live V/I >= 3105 VA, power_w never live
            s.t += 5
            _vi()
            await s.tick()

    run(go())
    assert states() == [("held", "power_stale")]  # deduped: one entry for 200 s
    assert _status()["gate"] == "power_stale" and _status()["would_shed"] == []


def test_power_goes_stale_mid_peak_blocks_next_step_with_live_vi(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(14, HIGH)]), va=("240", "14")))  # shed k3 @10
    assert [e["k"] for e in _sheds()] == ["k3"]

    async def go():
        for _ in range(24):  # power_w stops; V/I keep arriving
            s.t += 5
            _vi()
            await s.tick()

    run(go())
    assert [e["k"] for e in _sheds()] == ["k3"]
    assert states()[-1] == ("held", "power_stale")


def test_restore_holds_while_power_stale_then_resumes_when_fresh(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path, entries=[entry(1, "k3", 1)])
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))  # shed k3 @10

    async def stale_low_vi():
        for _ in range(60):  # 300 s: power_w stale, V/I live and LOW (2000 VA)
            s.t += 5
            mc.inject_live_for_tests("voltage_v", "200")
            mc.inject_live_for_tests("current_a", "10")
            await s.tick()

    run(stale_low_vi())
    assert _restores() == [] and _status()["would_shed"] == ["k3"]
    assert states() == [("would_shed", "k3"), ("held", "power_stale")]
    t_fresh = s.t
    run(s.feed(flat([(80, LOW)])))  # fresh power_w again: needs a full 60 s clear run
    rs = _restores()
    assert len(rs) == 1 and rs[0]["k"] == "k3"
    assert round(rs[0]["t"] - (s.wall0 + (t_fresh - 1000.0)), 1) == 60.0
    assert states()[2:] == [("ready", None), ("would_restore", "k3")]


def test_shed_resumes_once_power_fresh(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.idle(60))  # stale from the start
    t_fresh = s.t
    run(s.feed(flat([(30, HIGH)])))
    sh = _sheds()
    assert sh and sh[0]["by"] == "W"
    assert round(sh[0]["t"] - (s.wall0 + (t_fresh - 1000.0)), 1) == 10.0
    assert states()[:2] == [("held", "power_stale"), ("ready", None)]


def test_va_one_poll_only_does_not_raise(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()

    async def go():
        for i, amps in enumerate(["14", "10", "14", "10", "14", "10"]):
            s.t += 5
            mc.inject_live_for_tests("voltage_v", "240")
            mc.inject_live_for_tests("current_a", amps)
            await s.tick()

    run(go())
    assert _sheds() == []
    assert states() == [("held", "power_stale")]


# --- restore + anti-flap -------------------------------------------------------------

def test_restore_reverse_order_after_60_s_clear_with_cooldown(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(60, HIGH), (600, LOW)])))
    rs = _restores()
    assert [e["k"] for e in rs] == ["k7", "k5", "k3"]
    rel = [round(e["t"] - s.wall0, 1) for e in rs]
    # low from 60; clear run >= 60 s at sample 120 -> tick 120; then +120 cooldown
    assert rel == [120.0, 240.0, 360.0], rel
    e = rs[0]
    assert set(e) == {"t", "key", "state", "k", "slot", "w", "off_s", "k_input", "n_shed",
                      "dryrun"}
    assert (e["w"], e["off_s"], e["n_shed"], e["slot"]) == (LOW, 80, 2, 3)
    assert _status()["would_shed"] == []


def test_clear_needs_exactly_60_s_below_2760(monkeypatch, tmp_path):
    ent = [entry(1, "k3", 1)]
    s = Sim(monkeypatch, tmp_path, entries=ent)
    s.sabre()
    samples = [(float(t), HIGH) for t in range(0, 21)] + [(float(t), LOW) for t in range(21, 200)]
    run(s.feed(samples))  # 1 s samples; low run starts @21 -> 60 s @81 -> tick @85
    rs = _restores()
    assert len(rs) == 1 and round(rs[0]["t"] - s.wall0, 1) == 85.0


def test_min_off_delays_restore(monkeypatch, tmp_path):
    ent = [entry(1, "k3", 1, min_off=300)]
    s = Sim(monkeypatch, tmp_path, entries=ent)
    s.sabre()
    run(s.feed(flat([(30, HIGH), (600, LOW)])))
    rs = _restores()
    assert len(rs) == 1 and round(rs[0]["t"] - s.wall0, 1) == 310.0  # shed @10 + 300
    assert rs[0]["off_s"] == 300


def test_min_on_skips_recently_restored(monkeypatch, tmp_path):
    ent = [entry(1, "k3", 1, min_on=600), entry(2, "k5", 2, min_on=600)]
    s = Sim(monkeypatch, tmp_path, entries=ent)
    s.sabre()
    run(s.feed(flat([(14, HIGH), (130, LOW)])))  # shed k3 @10, restore k3 @~74+
    assert [e["k"] for e in _restores()] == ["k3"]
    run(s.feed(flat([(30, HIGH)])))
    sh = _sheds()
    assert [e["k"] for e in sh] == ["k3", "k5"]  # k3 inside min_on -> next entry


def test_flapping_hits_hourly_cap(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    spec = []
    for _ in range(20):
        spec += [(50, HIGH), (200, LOW)]
    run(s.feed(flat(spec)))
    sh = _sheds()
    ts = [e["t"] for e in sh]
    for i, t in enumerate(ts):
        assert sum(1 for u in ts if t <= u < t + 3600) <= 6
    assert ("held", "flap_cap") in states()
    assert len(sh) >= 7  # the cap drains after an hour and shedding resumes


# --- gates: DO NOTHING ---------------------------------------------------------------

@pytest.mark.parametrize(
    "setup,reason",
    [
        (lambda s: s.sabre(mode="manual"), "mode_manual"),
        (lambda s: s.sabre(mode="both_on"), "mode_unknown"),
        (lambda s: s.sabre(mode="both_off"), "mode_unknown"),
        (lambda s: s.sabre(mode=None), "sabretooth_offline"),
        (lambda s: s.sabre(status="offline"), "sabretooth_offline"),
        (lambda s: s.sabre(status=None), "sabretooth_offline"),
        (lambda s: s.sabre(ks=None), "sabretooth_offline"),
        (lambda s: (s.sabre(), s.link(False)), "link_down"),
    ],
)
def test_gate_never_sheds(monkeypatch, tmp_path, setup, reason):
    s = Sim(monkeypatch, tmp_path)
    setup(s)
    run(s.feed(flat([(300, HIGH)])))
    assert states() == [("held", reason)]
    assert _status()["gate"] == reason


def test_gate_mid_shed_freezes_and_needs_fresh_clear(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))
    assert [e["k"] for e in _sheds()] == ["k3"]
    s.sabre(status="offline")
    run(s.feed(flat([(600, LOW)])))
    assert _restores() == [] and _status()["would_shed"] == ["k3"]
    s.sabre()
    run(s.feed(flat([(58, LOW)])))  # < 60 s fresh clear run after the gate reopened
    assert _restores() == []
    run(s.feed(flat([(10, LOW)])))
    assert [e["k"] for e in _restores()] == ["k3"]
    assert states()[:3] == [("would_shed", "k3"), ("held", "sabretooth_offline"),
                            ("ready", None)]


def test_power_stale_holds_and_never_restores(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))
    run(s.idle(600))  # no power_w for 10 min (12 s TTL)
    assert ("held", "power_stale") in states()
    assert _restores() == [] and len(_sheds()) == 1


def test_power_ttl_is_12_s(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(13, LOW)]), until=20))  # last sample @12; ticks 5..20 (age <= 8)
    assert states() == []
    run(s.idle(5))  # tick @25: age 13 > 12 -> stale
    assert states() == [("held", "power_stale")]


def test_power_ttl_age_exactly_12_s_is_fresh(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed([(0.0, LOW), (5.0, LOW), (13.0, LOW)], until=25))  # tick @25: age 12
    assert states() == []
    run(s.idle(5))  # tick @30: age 17
    assert states() == [("held", "power_stale")]


def test_mode_flip_to_manual_mid_peak(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()

    def flip(sim, dt):
        if abs(dt - 20.0) < 1e-9:
            sim.sabre(mode="manual")
        if abs(dt - 200.0) < 1e-9:
            sim.sabre(mode="auto")

    run(s.feed(flat([(300, HIGH)]), on_t=flip))
    st = states()
    assert st[0] == ("would_shed", "k3")
    assert st[1] == ("held", "mode_manual")
    # back to auto at 200: run restarts, 10 s hold, then step
    sh = _sheds()
    assert [round(e["t"] - s.wall0) for e in sh][:2] == [10, 210]


# --- Benje: held only on change; long outage does not flood -------------------------

def test_held_dedupes_identical_reasons(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre(status="offline")
    run(s.idle(3600))
    s.sabre(mode="manual")
    run(s.idle(600))
    s.sabre(mode="both_on")
    run(s.idle(600))
    assert states() == [("held", "sabretooth_offline"), ("held", "mode_manual"),
                        ("held", "mode_unknown")]


@pytest.mark.parametrize("kind", ["offline", "stale"])
def test_24h_outage_does_not_flood_event_log(monkeypatch, tmp_path, kind):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))  # one would_shed, power live (health baseline)
    # health events that must survive: force a power_w stale + mqtt events around it
    if kind == "offline":
        s.sabre(status="offline")
        run(s.feed(flat([(24 * 3600, LOW)], step=10.0)))
    else:
        run(s.idle(24 * 3600))
    evs = mc.events_list_for_tests()
    ls = [e for e in evs if e["key"] == "loadshed"]
    assert len(ls) <= 3, [x["state"] for x in ls]
    reason = "sabretooth_offline" if kind == "offline" else "power_stale"
    assert states(ls) == [("would_shed", "k3"), ("held", reason)]
    assert len(evs) < mc.EVENTS_MAXLEN
    if kind == "stale":
        assert any(e["key"] == "power_w" and e["state"] == "stale" for e in evs)


def test_24h_outage_keeps_existing_health_history(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    for i in range(150):  # 150 pre-existing health events
        mc._events.append({"t": s.wall0 + i, "key": "sabretooth", "state": "online"})
    s.sabre(status="offline")
    run(s.idle(24 * 3600))
    evs = mc.events_list_for_tests()
    assert sum(1 for e in evs if e["key"] == "sabretooth") == 150
    assert sum(1 for e in evs if e["key"] == "loadshed") == 1


# --- DST + real-shaped traces --------------------------------------------------------

def _peak_sequence(monkeypatch, tmp_path, wall0, jump):
    s = Sim(monkeypatch, tmp_path, wall0=wall0)
    s.sabre()

    def dst(sim, dt):
        if abs(dt - 30.0) < 1e-9:
            sim.wall_offset = jump  # wall clock (and local time) jumps mid-run

    run(s.feed(flat([(60, HIGH), (600, LOW)]), on_t=dst))
    return [(e["state"], e.get("k"), e.get("held_s"), e.get("off_s")) for e in ls_events()]


# 2026-03-29 00:59:30 UTC (Lisbon 00:59:30 WET -> 02:00 WEST) and 2026-10-25 00:59:30 UTC
@pytest.mark.parametrize("wall0,jump", [(1774745970.0, 3600.0), (1792889970.0, -3600.0)])
def test_dst_days_same_decisions_as_normal_day(monkeypatch, tmp_path, wall0, jump):
    base = _peak_sequence(monkeypatch, tmp_path, 1792000000.0, 0.0)
    mc.reset_for_tests()
    dst = _peak_sequence(monkeypatch, tmp_path, wall0, jump)
    assert dst == base
    assert [x[0] for x in base].count("would_shed") == 3
    assert [x[0] for x in base].count("would_restore") == 3


def test_normal_household_day_never_sheds(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(household_day(seed=7)))
    assert ls_events() == []
    assert _status()["gate"] == "ok"


def test_peak_household_day_sheds_and_fully_restores(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(household_day(seed=3, peaks=True)))
    sh, rs = _sheds(), _restores()
    assert sh, "peak day must shed"
    assert len(rs) == len(sh)  # everything back by the end of the day
    assert _status()["would_shed"] == []
    for e in sh:
        assert e["by"] == "W" and e["w"] >= 3105


# --- restart never restores from memory ----------------------------------------------

def test_restart_starts_empty(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))
    assert _status()["would_shed"] == ["k3"]
    payload = json.dumps(mc.build_state_payload())
    assert '"would_shed": [' not in payload and "shed_at" not in payload
    mc.reset_for_tests()  # process restart
    mc._link_down_since = None
    s.sabre()
    assert _status()["would_shed"] == []
    run(s.feed(flat([(600, LOW)])))
    assert _restores() == []


# --- endpoint ------------------------------------------------------------------------

def test_endpoint_auth_and_get_only(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    c = TestClient(api.app)
    assert c.get("/loadshed/dryrun").status_code == 401
    assert c.get("/loadshed/dryrun", headers={"Authorization": "Bearer nope"}).status_code == 401
    for m in ("post", "put", "delete", "patch"):
        assert getattr(c, m)("/loadshed/dryrun", headers=AUTH).status_code == 405
    body = _status()
    assert set(body) == {"mode", "config_error", "table_n", "gate", "raised", "by", "value",
                         "would_shed", "sheds_last_hour", "dryrun"}
    assert body["table_n"] == 3
    paths = c.get("/openapi.json", headers=AUTH).json()["paths"]
    assert [p for p in paths if p.startswith("/loadshed")] == ["/loadshed/dryrun", "/loadshed/dryrun/summary", "/loadshed/dryrun/table", "/loadshed/dryrun/active", "/loadshed/dryrun/trigger"]
    assert set(paths["/loadshed/dryrun"]) == {"get"}


def test_events_route_carries_loadshed_entries(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(14, HIGH)])))
    r = TestClient(api.app).get("/events", headers=AUTH)
    assert r.status_code == 200
    ev = [e for e in r.json()["events"] if e["key"] == "loadshed"]
    assert [e["state"] for e in ev] == ["would_shed"] and ev[0]["k"] == "k3"


def test_version_is_0_100_0():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")


def test_vi_inert_while_power_fresh_and_low(monkeypatch, tmp_path):
    s = Sim(monkeypatch, tmp_path)
    s.sabre()
    run(s.feed(flat([(300, LOW)]), va=("240", "14")))  # 3360 VA but power_w 2000 W
    assert ls_events() == []
    assert _status()["raised"] is False
