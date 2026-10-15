"""v0.91 — today's peak power_w (GET /telemetry/mystique/power/peak).

Only surfaces that exist on main are touched (routes, inject helpers, apply/build state,
energy_today wall-clock hook, mqtt_worker with a fake client), so on main these fail on
behaviour (404 / missing key), never ImportError.
"""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient

from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

LIS = ZoneInfo("Europe/Lisbon")
_AUTH = {"Authorization": f"Bearer {os.environ['MAGNETO_API_TOKEN']}"}
PEAK = "/telemetry/mystique/power/peak"


def lis(y, mo, d, h, mi, s=0, fold=0) -> float:
    return datetime(y, mo, d, h, mi, s, tzinfo=LIS, fold=fold).timestamp()


class _Wall:
    def __init__(self, t: float) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def wall(monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "30")
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    w = _Wall(lis(2026, 10, 15, 19, 41))
    et.set_wall_time_for_tests(w)
    mc.reset_for_tests()
    sp.reset_fingerprint()
    mc._link_down_since = None
    yield w
    et.set_wall_time_for_tests(None)
    mc.reset_for_tests()
    sp.reset_fingerprint()


def _peak(auth=True):
    return TestClient(app).get(PEAK, headers=_AUTH if auth else {})


def _feed(wall, *pairs):
    for t, w in pairs:
        wall.t = t
        mc.inject_live_for_tests("power_w", str(w))


# --- 1 basics -------------------------------------------------------------------
def test_401_then_503_before_first_sample(wall):
    assert _peak(auth=False).status_code == 401
    r = _peak()
    assert r.status_code == 503
    assert r.json()["detail"] == "no power peak today yet"


def test_peak_body_and_max(wall):
    _feed(wall, (lis(2026, 10, 15, 7, 12), 500), (lis(2026, 10, 15, 19, 41, 5), 3184),
          (lis(2026, 10, 15, 20, 0), 2000))
    r = _peak()
    assert r.status_code == 200, r.text
    b = r.json()
    assert b["peak_w"] == 3184.0
    assert b["day"] == "2026-10-15" and b["tz"] == "Europe/Lisbon"
    assert b["hhmm"] == "19:41"
    assert b["peak_at"] == "2026-10-15T19:41:05+01:00"
    assert b["peak_t"] == lis(2026, 10, 15, 19, 41, 5)


def test_tie_keeps_earliest(wall):
    _feed(wall, (lis(2026, 10, 15, 8, 0), 1500), (lis(2026, 10, 15, 9, 0), 1500))
    assert _peak().json()["hhmm"] == "08:00"


# --- 2 rejects ------------------------------------------------------------------
@pytest.mark.parametrize("bad", ["nan", "inf", "-inf", "abc", "-50"])
def test_rejected_values_never_peak(wall, bad):
    _feed(wall, (lis(2026, 10, 15, 8, 0), 700))
    wall.t = lis(2026, 10, 15, 9, 0)
    mc.inject_live_for_tests("power_w", bad)
    b = _peak().json()
    assert b["peak_w"] == 700.0 and b["hhmm"] == "08:00"


def test_peak_max_w_10001_ignored_10000_counts(wall):
    _feed(wall, (lis(2026, 10, 15, 8, 0), 900), (lis(2026, 10, 15, 9, 0), 10001))
    assert _peak().json()["peak_w"] == 900.0
    _feed(wall, (lis(2026, 10, 15, 10, 0), 10000))
    b = _peak().json()
    assert b["peak_w"] == 10000.0 and b["hhmm"] == "10:00"
    # history / last value are not filtered (peak only)
    assert mc.get_last_power_w() == 10000.0


def test_retained_never_peak(wall):
    _feed(wall, (lis(2026, 10, 15, 8, 0), 800))
    mc.inject_retain_for_tests("power_w", "9999")
    assert _peak().json()["peak_w"] == 800.0


def test_first_live_after_link_up_skipped(wall):
    mc.mark_link_up_for_tests()
    _feed(wall, (lis(2026, 10, 15, 8, 0), 9000))  # skipped (Q2)
    assert _peak().status_code == 503
    _feed(wall, (lis(2026, 10, 15, 8, 0, 2), 500))
    assert _peak().json()["peak_w"] == 500.0
    mc.mark_link_up_for_tests()  # reconnect
    _feed(wall, (lis(2026, 10, 15, 8, 1), 7000))  # skipped again
    _feed(wall, (lis(2026, 10, 15, 8, 1, 2), 600))
    assert _peak().json()["peak_w"] == 600.0


# --- 3 worker path --------------------------------------------------------------
class _Msg:
    def __init__(self, topic: str, payload: str, retain: bool = False):
        self.topic = topic
        self.payload = payload.encode()
        self.retain = retain


def _run_worker(monkeypatch, steps):
    """steps: list of (_Msg | callable). Callables run between messages."""
    stop = asyncio.Event()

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
                for s in steps:
                    if callable(s):
                        s()
                        continue
                    yield s
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    monkeypatch.setattr(mc.aiomqtt, "Client", FakeClient)
    asyncio.run(asyncio.wait_for(mc.mqtt_worker(stop), 10))


def test_worker_path_live_retained_and_skip(wall, monkeypatch):
    P = mc.POWER_TOPIC
    _run_worker(monkeypatch, [
        _Msg(P, "8000"),               # first live after link-up: skipped
        _Msg(P, "1200"),
        _Msg(P, "5000", retain=True),  # retained: never the peak
        _Msg(P, "nan"),
        _Msg(P, "1500"),
        _Msg(P, "1400"),
    ])
    b = _peak().json()
    assert b["peak_w"] == 1500.0, b


def test_worker_rate_limited_save_on_new_peak(wall, monkeypatch, tmp_path):
    state = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    clk = {"t": 5000.0}
    monkeypatch.setattr(mc, "_clock", lambda: clk["t"])
    calls: list[dict] = []
    real = mc.save_state_now

    async def counting():
        await real()
        calls.append(json.loads(state.read_text()))

    monkeypatch.setattr(mc, "save_state_now", counting)
    P = mc.POWER_TOPIC

    def adv(s):
        def f():
            clk["t"] += s
        return f

    _run_worker(monkeypatch, [
        _Msg(P, "100"),   # skipped (first after link-up)
        _Msg(P, "1200"),  # new peak -> save #1
        adv(5), _Msg(P, "1300"),  # new peak inside 30 s -> no save yet
        adv(10), _Msg(P, "1350"),  # still inside 30 s
        adv(16), _Msg(P, "900"),   # 31 s after save #1, peak pending -> save #2
        adv(1), _Msg(P, "800"),    # nothing pending
    ])
    assert len(calls) == 2, calls
    assert calls[0]["power_peak"]["w"] == 1200.0
    assert calls[1]["power_peak"]["w"] == 1350.0
    assert calls[1]["schema_version"] == 1


# --- 4 midnight / DST -----------------------------------------------------------
def test_midnight_reset(wall):
    _feed(wall, (lis(2026, 10, 15, 23, 59, 58), 4000))
    assert _peak().json()["peak_w"] == 4000.0
    wall.t = lis(2026, 10, 16, 0, 0, 1)
    assert _peak().status_code == 503  # lazy reset on read
    _feed(wall, (lis(2026, 10, 16, 0, 0, 3), 300))
    b = _peak().json()
    assert b["day"] == "2026-10-16" and b["peak_w"] == 300.0 and b["hhmm"] == "00:00"


def test_dst_spring_forward_23h_day(wall):
    _feed(wall, (lis(2026, 3, 28, 23, 30), 5000))
    _feed(wall, (lis(2026, 3, 29, 0, 30), 200), (lis(2026, 3, 29, 3, 30), 900))
    b = _peak().json()
    assert b["day"] == "2026-03-29" and b["peak_w"] == 900.0
    assert b["hhmm"] == "03:30" and b["peak_at"].endswith("+01:00")
    wall.t = lis(2026, 3, 29, 23, 59, 59)
    assert _peak().status_code == 200
    wall.t = lis(2026, 3, 30, 0, 0, 0)
    assert _peak().status_code == 503


def test_dst_fall_back_25h_day(wall):
    a = lis(2026, 10, 25, 1, 30, fold=0)  # WEST +01:00
    b_ = lis(2026, 10, 25, 1, 30, fold=1)  # WET +00:00, one hour later
    assert b_ - a == 3600
    _feed(wall, (a, 1000), (b_, 2000))
    b = _peak().json()
    assert b["day"] == "2026-10-25" and b["peak_w"] == 2000.0
    assert b["hhmm"] == "01:30" and b["peak_at"] == "2026-10-25T01:30:00+00:00"
    wall.t = lis(2026, 10, 25, 23, 59, 59)  # 25 h after local midnight - 1 s
    assert _peak().status_code == 200
    wall.t = lis(2026, 10, 26, 0, 0, 0)
    assert _peak().status_code == 503


# --- 5 restore ------------------------------------------------------------------
def _today_row(**kw):
    row = {"tz": "Europe/Lisbon", "day": "2026-10-15", "w": 3000.0, "t": lis(2026, 10, 15, 12, 5)}
    row.update(kw)
    return row


def _apply(row):
    mc.apply_state_payload({"schema_version": 1, "power_peak": row})


def test_restore_same_day_served(wall):
    _apply(_today_row())
    b = _peak().json()
    assert b["peak_w"] == 3000.0 and b["hhmm"] == "12:05"


@pytest.mark.parametrize(
    "bad",
    [
        {"day": "2026-10-14", "t": lis(2026, 10, 14, 12, 0)},  # yesterday
        {"tz": "UTC"},
        {"t": lis(2026, 10, 14, 23, 0)},  # t outside its day
        {"t": lis(2026, 10, 15, 19, 43)},  # future (> now + 60 s)
        {"w": "3000"},
        {"w": True},
        {"w": float("nan")},
        {"w": 10001.0},
        {"w": -1.0},
        {"day": "15-10-2026"},
    ],
)
def test_restore_rejects_junk(wall, bad):
    _apply(_today_row(**bad))
    assert _peak().status_code == 503
    # dropped, not just hidden: never re-exported to state.json
    assert "power_peak" not in mc.build_state_payload()


def test_restore_then_lower_live_keeps_restored(wall):
    _apply(_today_row())
    _feed(wall, (lis(2026, 10, 15, 19, 0), 2500))
    assert _peak().json()["peak_w"] == 3000.0
    _feed(wall, (lis(2026, 10, 15, 19, 1), 3100))
    assert _peak().json()["peak_w"] == 3100.0


def test_restore_never_lowers_live(wall):
    _feed(wall, (lis(2026, 10, 15, 13, 0), 3500))
    _apply(_today_row())
    b = _peak().json()
    assert b["peak_w"] == 3500.0 and b["hhmm"] == "13:00"


def test_persist_roundtrip(wall):
    _feed(wall, (lis(2026, 10, 15, 18, 0), 2222))
    payload = mc.build_state_payload()
    assert payload["power_peak"]["w"] == 2222.0
    assert payload["power_peak"]["day"] == "2026-10-15"
    mc.reset_for_tests()
    mc.apply_state_payload({"schema_version": 1, **payload})
    assert _peak().json()["peak_w"] == 2222.0


# --- 6 no 504 when power is stale -----------------------------------------------
def test_peak_200_while_power_stale(wall, monkeypatch):
    clk = {"t": 100.0}
    monkeypatch.setattr(mc, "_clock", lambda: clk["t"])
    _feed(wall, (lis(2026, 10, 15, 18, 0), 1800))
    clk["t"] += 60
    assert TestClient(app).get("/telemetry/mystique/power", headers=_AUTH).status_code == 504
    assert _peak().status_code == 200
