"""v0.89 — Mystique power_w every ~2 s: the 1 h history endpoint must hold all of it."""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.pop("MAGNETO_STATE_PATH", None)

from fastapi.testclient import TestClient

from app import mqtt_cache as mc
from app.main import app

_AUTH = {"Authorization": f"Bearer {os.environ['MAGNETO_API_TOKEN']}"}
T0 = 1_790_000_000.0


class _Clock:
    def __init__(self, t: float) -> None:
        self.t = t

    def time(self) -> float:
        return self.t


@pytest.fixture
def clock(monkeypatch):
    c = _Clock(T0)
    monkeypatch.setattr(mc.time, "time", c.time)
    mc.reset_for_tests()
    mc._power_history.clear()
    yield c
    mc._power_history.clear()
    mc.reset_for_tests()


def _feed(clock: _Clock, n: int, step_s: float) -> None:
    for i in range(n):
        clock.t = T0 + i * step_s
        mc.inject_live_for_tests("power_w", str(100 + i))


def _history() -> dict:
    r = TestClient(app).get("/telemetry/mystique/power/history", headers=_AUTH)
    assert r.status_code == 200, r.text
    return r.json()


def test_one_hour_of_2s_samples_all_returned(clock):
    # 1 h @ 2 s = 1800 samples, spanning 3598 s (< 3600 s window)
    _feed(clock, 1800, 2.0)
    body = _history()
    assert body["window_s"] == 3600
    s = body["samples"]
    assert len(s) == 1800, len(s)
    assert s[0] == [T0, 100.0]  # oldest still present (not evicted by a 720 cap)
    assert s[-1] == [T0 + 1799 * 2.0, 1899.0]
    assert body["min_w"] == 100.0 and body["max_w"] == 1899.0


def test_10s_samples_still_work(clock):
    # 1 h @ 10 s = 360 samples, plus 60 older ones outside the window that must be pruned
    _feed(clock, 420, 10.0)
    body = _history()
    s = body["samples"]
    cutoff = clock.t - 3600
    assert all(t >= cutoff for t, _ in s)
    assert len(s) == 361, len(s)  # t in [cutoff, now] at 10 s steps, inclusive
    assert s[-1] == [T0 + 419 * 10.0, 519.0]
    assert [b[0] - a[0] for a, b in zip(s, s[1:])] == [10.0] * 360
