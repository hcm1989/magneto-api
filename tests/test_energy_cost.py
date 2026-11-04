"""v1.53 — GET /telemetry/mystique/energy/cost (paper d0aad0fb, T1–T8).

E2E via TestClient + inject helpers only (no energy_cost import at collection), so every test
fails behaviourally with 404 on main 07f85e40, not ImportError. Dummy token only.
"""
from __future__ import annotations

import hashlib
import os
from datetime import datetime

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

from app import energy_days as edays
from app import energy_hours as eh
from app import energy_snapshots as esnap
from app import energy_today as et
from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

_AUTH = {"Authorization": "Bearer ci-dummy-token-not-a-secret"}
_BAD = {"Authorization": "Bearer wrong-on-purpose"}
LX = ZoneInfo("Europe/Lisbon")
URL = "/telemetry/mystique/energy/cost"
# repr(mc.TOPICS) at main 07f85e40 (49 topics)
TOPICS_SHA_MAIN = "43fb6571536c80e9582dacecded90e0bf3740612ece2e4e3f9dff25911e4e946"


def _reset_all():
    mc.reset_for_tests()
    et.reset_for_tests()
    edays.reset_for_tests()
    eh.reset_for_tests()
    esnap.reset_for_tests()
    et.set_wall_time_for_tests(None)


@pytest.fixture(autouse=True)
def _reset(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(tmp_path / "state.json"))
    _reset_all()
    sp.reset_fingerprint()
    yield
    _reset_all()


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def _epoch(y, m, d, hh=0, mm=0, ss=0) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=LX).timestamp()


def _prime(t0: float, base: int = 6_288_000) -> int:
    et.set_wall_time_for_tests(lambda: t0)
    mc.mark_link_up_for_tests()
    mc.inject_live_for_tests("energy_wh", str(base))
    t1 = t0 + 10
    et.set_wall_time_for_tests(lambda: t1)
    off = base + 231
    mc.inject_live_for_tests("energy_wh", str(off))
    return off


def _today_wh(client) -> int:
    r = client.get("/telemetry/mystique/energy/days?days=1", headers=_AUTH)
    assert r.status_code == 200, r.text
    return int(r.json()["days"][-1]["wh"])


def _set_today(client, t: float, target_wh: int) -> None:
    """Advance the meter so today's Wh == target_wh (one live sample)."""
    cur = _today_wh(client)
    raw = mc.get_last_energy_wh()
    et.set_wall_time_for_tests(lambda: t)
    mc.inject_live_for_tests("energy_wh", str(int(raw) + target_wh - cur))
    assert _today_wh(client) == target_wh


def test_t1_401_without_and_with_wrong_token(client):
    _prime(_epoch(2026, 11, 6, 12))
    assert client.get(URL, headers=_AUTH).status_code != 404  # 404 on main
    assert client.get(URL).status_code == 401
    assert client.get(URL, headers=_BAD).status_code == 401
    assert client.get(URL + "?days=0").status_code == 401  # 401 precedes 422


def test_t2_503_no_energy_wh_yet(client):
    r = client.get(URL, headers=_AUTH)
    assert r.status_code == 503, r.text
    assert r.json()["detail"] == "no energy_wh yet"


def test_t3_504_link_down_past_grace(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    t = _epoch(2026, 11, 6, 12)
    et.set_wall_time_for_tests(lambda: t)
    mc.inject_live_for_tests("energy_wh", "1000000")
    mc._link_down_since = mc._clock() - 60.0
    mc._link_down_wall = t - 60.0
    r = client.get(URL, headers=_AUTH)
    assert r.status_code == 504, r.text
    assert "energy_wh stale: mqtt link down" in r.json()["detail"]


def test_t4_exact_paper_example(client):
    t0 = _epoch(2026, 11, 6, 9, 0, 0)
    _prime(t0)
    edays.seal_day("2026-11-04", 7350, False)
    _set_today(client, t0 + 60, 2100)
    r = client.get(URL + "?days=3", headers=_AUTH)
    assert r.status_code == 200, r.text
    b = r.json()
    assert b["schema_version"] == 1
    assert b["tz"] == "Europe/Lisbon"
    assert b["days_requested"] == 3
    assert b["prices"] == {
        "energy_eur_per_kwh": 0.1638,
        "power_eur_per_day": 0.2833,
        "source": "bill_check",
        "vat_included": False,
    }
    d = b["days"]
    assert d[0] == {"day": "2026-11-04", "wh": 7350, "kwh": 7.35, "partial": False, "today": False,
                    "energy_eur": 1.2, "power_eur": 0.28, "total_eur": 1.48}
    assert d[1] == {"day": "2026-11-05", "wh": None, "kwh": None, "partial": True, "today": False,
                    "energy_eur": None, "power_eur": 0.28, "total_eur": None}
    assert d[2]["day"] == "2026-11-06" and d[2]["today"] is True
    assert d[2]["wh"] == 2100 and d[2]["kwh"] == 2.1
    assert d[2]["energy_eur"] == 0.34 and d[2]["power_eur"] == 0.28 and d[2]["total_eur"] == 0.62
    t = b["totals"]
    assert t["days_priced"] == 2 and t["days_missing"] == 1
    assert t["days_partial"] == sum(1 for x in d if x["partial"])
    assert t["kwh"] == 9.45 and t["energy_eur"] == 1.54
    assert t["power_eur"] == 0.85 and t["total_eur"] == 2.39


def test_t5_422_with_valid_token(client):
    _prime(_epoch(2026, 11, 6, 12))
    assert client.get(URL + "?days=1", headers=_AUTH).status_code == 200  # 404 on main
    assert client.get(URL + "?days=31", headers=_AUTH).status_code == 200
    assert client.get(URL + "?days=0", headers=_AUTH).status_code == 422
    assert client.get(URL + "?days=32", headers=_AUTH).status_code == 422


def test_t6_missing_day_null_and_power_every_day(client):
    _prime(_epoch(2026, 11, 6, 12))
    r = client.get(URL + "?days=2", headers=_AUTH)
    assert r.status_code == 200, r.text
    b = r.json()
    y = b["days"][0]
    assert y["wh"] is None and y["energy_eur"] is None and y["total_eur"] is None
    assert y["power_eur"] == 0.28
    assert b["totals"]["days_missing"] == 1
    assert b["totals"]["power_eur"] == 0.57  # r2(2 x 0.2833) = 0.5666 -> 0.57


def test_t7_rows_match_energy_days(client):
    t0 = _epoch(2026, 11, 6, 12)
    _prime(t0)
    edays.seal_day("2026-11-01", 4321, True)
    edays.seal_day("2026-11-03", 999, False)
    c = client.get(URL + "?days=7", headers=_AUTH)
    d = client.get("/telemetry/mystique/energy/days?days=7", headers=_AUTH)
    assert c.status_code == 200 and d.status_code == 200
    cr = [(x["day"], x["wh"], x["partial"]) for x in c.json()["days"]]
    dr = [(x["day"], x["wh"], x["partial"]) for x in d.json()["days"]]
    assert cr == dr
    assert c.json()["as_of"] == d.json()["as_of"]


def test_t8_topics_unchanged(client):
    _prime(_epoch(2026, 11, 6, 12))
    assert client.get(URL, headers=_AUTH).status_code == 200  # 404 on main
    assert len(mc.TOPICS) == 49
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA_MAIN
