"""v1.79 — memoized list_hour_starts.

T1 guards the Lisbon minute-walk against the pre-memoize body (main 4c8303bc).
T2 checks a fresh list per call and the 23 h / 25 h days.
T3 times 50 x snapshot_days(v, 31); it fails on the uncached walk.
T4 compares route bytes with the reference walk and with the memoized helper.
Dummy bearer only. No network.
"""
from __future__ import annotations

import json
import os
import time
from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from zoneinfo import ZoneInfo

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.setdefault("MAGNETO_ENERGY_MAX_KW", "5")

from app import energy_days as edays
from app import energy_hours as eh
from app import energy_snapshots as esnap
from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.energy_today import iso_offset
from app.main import app

_AUTH = {"Authorization": "Bearer ci-dummy-token-not-a-secret"}
LX = ZoneInfo("Europe/Lisbon")
_DAYS = "/telemetry/mystique/energy/days?days=31"
_HOURS = "/telemetry/mystique/energy/hours"
_COST = "/telemetry/mystique/energy/cost?days=31"
_SNAPSHOT = "/telemetry/mystique/energy/snapshot?days=31"
_ROUTES = (_DAYS, _HOURS, _COST, _SNAPSHOT)


def _ref_list_hour_starts(day_iso: str, tz: ZoneInfo) -> list[str]:
    """Local hour-start ISO strings (with offset) for a calendar day — 23/24/25."""
    y, m, d = (int(x) for x in day_iso.split("-"))
    day_start = datetime(y, m, d, 0, 0, 0, tzinfo=tz)
    # Cover the local day via UTC minute walk (DST-safe; catches fold repeats).
    t0 = day_start.astimezone(timezone.utc) - timedelta(hours=3)
    out: list[str] = []
    for i in range(36 * 60):
        utc = t0 + timedelta(minutes=i)
        loc = utc.astimezone(tz)
        if loc.date().isoformat() != day_iso:
            continue
        if loc.minute == 0 and loc.second == 0 and loc.microsecond == 0:
            s = iso_offset(loc)
            if not out or out[-1] != s:
                out.append(s)
    return out


class _Clock:
    def __init__(self, wall: float) -> None:
        self.wall = wall
        self.mono = 80_000.0

    def tick(self, seconds: float) -> None:
        self.wall += seconds
        self.mono += seconds


def _reset_state() -> None:
    mc.reset_for_tests()
    et.reset_for_tests()
    edays.reset_for_tests()
    eh.reset_for_tests()
    esnap.reset_for_tests()
    sp.reset_fingerprint()
    et.set_wall_time_for_tests(None)


@pytest.fixture(autouse=True)
def _reset(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    _reset_state()
    yield
    _reset_state()


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def _freeze(monkeypatch, when: datetime) -> _Clock:
    clock = _Clock(when.timestamp())
    monkeypatch.setattr(time, "time", lambda: clock.wall)
    monkeypatch.setattr(mc, "_clock", lambda: clock.mono)
    et.set_wall_time_for_tests(lambda: clock.wall)
    return clock


def _prime(clock: _Clock, base: int = 6_288_000) -> float:
    """Two live energy_wh samples 10 s apart, as tests/test_energy_days.py::_inject_prime."""
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", str(base))
    clock.tick(10)
    mc.inject_live_for_tests("energy_wh", str(base + 231))
    return float(mc.get_last_energy_wh())


def _each_lisbon_day():
    d = date(2020, 1, 1)
    end = date(2030, 12, 31)
    while d <= end:
        yield d.isoformat()
        d += timedelta(days=1)


def test_t1_matches_reference_minute_walk():
    for day in _each_lisbon_day():
        assert eh.list_hour_starts(day, LX) == _ref_list_hour_starts(day, LX), day


def test_t2_mutation_does_not_leak_and_dst_lengths():
    day = "2026-06-15"
    first = eh.list_hour_starts(day, LX)
    first.append("mutated")
    first.clear()
    second = eh.list_hour_starts(day, LX)
    assert second == _ref_list_hour_starts(day, LX)
    assert second is not first
    assert len(eh.list_hour_starts("2026-10-25", LX)) == 25
    assert len(eh.list_hour_starts("2026-03-29", LX)) == 23


def test_t3_fifty_snapshot_days_31_under_one_second(monkeypatch):
    clock = _freeze(monkeypatch, datetime(2026, 11, 10, 12, 0, 0, tzinfo=LX))
    v = _prime(clock)
    started = time.perf_counter()
    body = None
    for _ in range(50):
        body = edays.snapshot_days(v, 31)
    elapsed = time.perf_counter() - started
    assert body is not None and body["days_requested"] == 31 and len(body["days"]) == 31
    assert any(row["day"] == "2026-10-25" and row["dst_hours"] == 25 for row in body["days"])
    assert elapsed < 1.0, elapsed


def _fetch(client: TestClient) -> list[tuple[int, bytes]]:
    return [(r.status_code, r.content) for r in (client.get(path, headers=_AUTH) for path in _ROUTES)]


def test_t4_reference_and_memoized_bytes_match(client, monkeypatch):
    scenes = (
        (datetime(2026, 4, 5, 12, 0, 0, tzinfo=LX), "2026-03-29", 23),
        (datetime(2026, 11, 10, 12, 0, 0, tzinfo=LX), "2026-10-25", 25),
    )
    real = eh.list_hour_starts
    for when, dst_day, dst_hours in scenes:
        _reset_state()
        clock = _freeze(monkeypatch, when)
        _prime(clock)
        monkeypatch.setattr(eh, "list_hour_starts", _ref_list_hour_starts)
        ref_a = _fetch(client)
        ref_b = _fetch(client)
        monkeypatch.setattr(eh, "list_hour_starts", real)
        # Warm the memoized helper, then read each route twice.
        anchor = when.date().isoformat()
        real(anchor, LX)
        real(anchor, LX)
        warm_a = _fetch(client)
        warm_b = _fetch(client)
        assert ref_a == ref_b == warm_a == warm_b
        for status, _content in warm_b:
            assert status == 200
        days = json.loads(warm_b[0][1])
        hit = [row for row in days["days"] if row["day"] == dst_day]
        assert len(hit) == 1 and hit[0]["dst_hours"] == dst_hours
