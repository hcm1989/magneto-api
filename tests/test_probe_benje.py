"""Independent v0.85 probes (run with cwd = repo root)."""
import json, math, os, random, sys, time
sys.path.insert(0, os.getcwd())
sys.path.insert(0, os.path.join(os.getcwd(), "tests"))
from test_energy_days import _reset, client, _epoch, _inject_prime, _get_days, _get_today, LX, _eh, _edays  # noqa
from app import energy_today as et, mqtt_cache as mc, state_persist as sp
import pytest
from datetime import datetime, timedelta

def at(t): et.set_wall_time_for_tests(lambda t=t: t)
def put(t, wh): at(t); mc.inject_live_for_tests("energy_wh", str(wh))
def row(body, d): return next(r for r in body["days"] if r["day"] == d)

def _roll(t0=None):
    t0 = t0 or _epoch(2026, 10, 13, 22, 0)
    off = _inject_prime(t0, 6_000_000)
    put(_epoch(2026,10,13,23,55), off + 2000)       # carry candidate
    put(_epoch(2026,10,14,0,5), off + 2100)         # day open with carry
    return off

def test_same_day_rebaseline_up_after_roll_yesterday(client):
    off = _roll()
    sealed = _edays().get_sealed("2026-10-13")
    t = _epoch(2026,10,14,1,0)
    for m in (0, 6, 11):                              # jump far above (meter swap)
        put(t + m*60, 9_000_000)
    d = _get_days(client, 3).json(); y = row(d, "2026-10-13")
    td = _get_today(client).json()
    print("sealed", sealed, "days yday", y, "today yday", td["yesterday_kwh"], td["yesterday_partial"])
    assert y["wh"] == sealed["wh"], "yesterday row changed by today's re-baseline (phantom)"

def test_same_day_rebaseline_down_after_roll_yesterday(client):
    off = _roll()
    sealed = _edays().get_sealed("2026-10-13")
    t = _epoch(2026,10,14,1,0)
    for m in (0, 6, 11):
        put(t + m*60, 1_000_000)
    d = _get_days(client, 3).json(); y = row(d, "2026-10-13"); td = _get_today(client).json()
    print("sealed", sealed, "days yday", y, "today yday", td["yesterday_kwh"], td["yesterday_partial"])
    assert y["kwh"] == td["yesterday_kwh"], "rule 1 broken"
    assert y["wh"] == sealed["wh"]

def test_cross_midnight_rebaseline_seal(client):
    t0 = _epoch(2026,10,13,22,0); off = _inject_prime(t0, 6_000_000)
    put(_epoch(2026,10,13,23,40), off + 1500)
    for t in (_epoch(2026,10,13,23,50), _epoch(2026,10,13,23,56), _epoch(2026,10,14,0,1)):
        put(t, 9_000_000)                              # confirm crosses midnight
    s = _edays().get_sealed("2026-10-13"); print("sealed 10-13", s, "today", _get_today(client).json())
    assert s is not None and s["partial"] is True and s["wh"] <= 1500 + 231, s

def test_huge_int_and_list_restore_no_crash():
    ed = _edays()
    ed.import_from_persist({"days": {"2026-10-10": {"wh": 10**400, "partial": False}, "2026-10-09": {"wh": 5, "partial": False}}})
    print("after huge int:", ed.get_sealed("2026-10-09"))
    ed.import_from_persist({"days": [1]*10**6}); ed.import_from_persist({"days": {f"2026-01-{i%28+1:02d}x{i}": 1 for i in range(200000)}})
    ed.import_from_persist("Infinity"); ed.import_from_persist({"days": {"2026-10-10": {"wh": "Infinity"}}})
    ed.import_from_persist({"days": {"2026-10-10": {"wh": 1e300, "partial": False}}}); print("1e300 ->", ed.get_sealed("2026-10-10"))

def test_state_file_infinity_startup(tmp_path, monkeypatch):
    p = tmp_path / "state.json"; monkeypatch.setenv("MAGNETO_STATE_PATH", str(p))
    p.write_text('{"schema_version":1,"energy_days":{"tz":"Europe/Lisbon","days":{"2026-10-10":{"wh":Infinity,"partial":false},"2026-10-11":{"wh":7,"partial":"no"}}}}')
    from fastapi.testclient import TestClient
    from app.main import app
    with TestClient(app) as c:
        assert c.get("/health").status_code == 200

def test_backfill_idempotent_across_restart(tmp_path, monkeypatch):
    from app import energy_snapshots as es
    p = tmp_path / "state.json"; monkeypatch.setenv("MAGNETO_STATE_PATH", str(p))
    at(_epoch(2026,10,14,12,0))
    snaps = {d:{"wh":w,"t":d+"T00:01:00+01:00","late":d=="2026-10-12"} for d,w in [("2026-10-10",1000),("2026-10-11",3000),("2026-10-12",7000),("2026-10-13",8000)]}
    mc.apply_state_payload({"schema_version":1,"energy_snapshots":snaps})
    ed=_edays(); first={d:ed.get_sealed(d) for d in ["2026-10-10","2026-10-11","2026-10-12"]}; print("backfill", first, "snaps", len(es.get_snapshots()))
    payload = mc.build_state_payload(); txt = json.dumps(payload)
    for _ in range(3):
        ed.reset_for_tests(); es.reset_for_tests(); mc.apply_state_payload(json.loads(txt)); txt2 = json.dumps(mc.build_state_payload())
        assert txt2 == txt
    assert first["2026-10-11"] is not None

def test_randomized_invariants_with_rebaseline_gaps_restarts(client, tmp_path, monkeypatch):
    p = tmp_path / "state.json"; monkeypatch.setenv("MAGNETO_STATE_PATH", str(p))
    fails = []
    for seed in range(60):
        mc.reset_for_tests(); et.reset_for_tests(); _edays().reset_for_tests(); _eh().reset_for_tests(); sp.reset_fingerprint()
        rng = random.Random(seed); t = _epoch(2026, 3, 27, 20, 0) if seed % 3 == 0 else _epoch(2026, 10, 23, 20, 0)
        wh = _inject_prime(t, 3_000_000 + seed*1000); t += 20
        for step in range(rng.randint(20, 60)):
            k = rng.random()
            if k < 0.05: wh = rng.choice([wh - rng.randint(2000, 50000), wh + rng.randint(5000, 90000)])  # rebaseline-ish
            elif k < 0.1:
                txt = json.dumps(mc.build_state_payload()); mc.reset_for_tests(); et.reset_for_tests(); _edays().reset_for_tests(); _eh().reset_for_tests(); mc.apply_state_payload(json.loads(txt)); mc.mark_link_up_for_tests()
            else: wh += rng.randint(0, 400)
            t += rng.choice([60, 300, 600, 1800, 3600, 7200])
            put(t, wh)
            r = _get_days(client, 7)
            if r.status_code != 200: continue
            d = r.json(); tdr = _get_today(client)
            if tdr.status_code != 200: continue
            td = tdr.json(); today = d["days"][-1]
            st = et.get_state(); hs = sum(int(b["wh"]) for b in _eh()._days.get(st.day, {}).values())
            yd = d["days"][-2]
            for rr in d["days"]:
                if rr["wh"] is not None and (rr["wh"] < 0 or rr["kwh"] != float(et.kwh_tenths(rr["wh"]))): fails.append((seed, step, "row", rr))
            if today["kwh"] != td["today_kwh"]: fails.append((seed, step, "today", today["kwh"], td["today_kwh"]))
            if hs != today["wh"]: fails.append((seed, step, "hours", hs, today["wh"]))
            if td["yesterday_kwh"] is not None and yd["kwh"] != td["yesterday_kwh"]: fails.append((seed, step, "yday", yd["kwh"], td["yesterday_kwh"]))
            if [x["day"] for x in d["days"]] != sorted(x["day"] for x in d["days"]) or len(d["days"]) != 7: fails.append((seed, step, "shape"))
            for rr in d["days"]:
                exp = len(_eh().list_hour_starts(rr["day"], LX))
                if rr["dst_hours"] != exp: fails.append((seed, step, "dst"))
    kinds = {}
    for f in fails: kinds.setdefault(f[2], []).append(f)
    print({k: (len(v), v[:2]) for k, v in kinds.items()})
    assert not fails
