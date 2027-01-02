"""v1.64 — GET /telemetry/mystique/energy/months (paper r4 §7.1).

In-process only. Dummy bearer. Fake broker on 127.0.0.1 only.
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import time
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from fastapi.testclient import TestClient

from app import bill_check as bc
from app import energy_snapshots as es
from app import energy_today as et
from app import mqtt_cache as mc
from app.main import app
from fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "dummy-v164-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/months"
BILL = "/telemetry/mystique/energy/bill-check"
SOURCE = "magneto-api Lisbon-midnight energy_wh snapshots"
AS_OF = 1794225600.0  # 2026-11-09T12:00:00+00:00
PENDING_AT = 1793491205.0  # 2026-11-01T00:00:05+00:00
FIRST_AT = 1793493000.0  # 2026-11-01T00:30:00+00:00
EARLY = 1577836800.0  # 2020-01-01T00:00:00+00:00, before any fixture snap
SERIES_START = date(2025, 10, 1)
SERIES_BASE = 1_000_000
FIXTURE = ROOT / "tests/fixtures/v164_energy_months.json"
FIXTURE_SHA = "42f93f04eada4fa2345da76c8dda27c5dcf8f568b0580b7f14354b4192fc81ea"
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
MQTT_CACHE_SHA = "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148"
SNAPSHOTS_SHA = "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1"
BILL_CHECK_SHA = "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a"
ROW_KEYS = {
    "month", "start_day", "end_day", "days_in_month", "days_covered", "status",
    "reason", "snap_start", "snap_end", "wh", "kwh",
}
BODY_KEYS = {
    "schema_version", "source", "tz", "as_of", "as_of_t", "today",
    "months_requested", "snapshots", "months", "totals",
}
TOTAL_KEYS = {
    "months_ok", "months_partial", "months_unknown", "months_pending",
    "months_in_progress",
}
TZ = ZoneInfo("Europe/Lisbon")


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("MQTT_PORT", "1")
    mc.reset_for_tests()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    et.set_wall_time_for_tests(None)
    bc.reset_for_tests()


def kwh_oracle(wh: int) -> float:
    """Independent of kwh_tenths: Decimal half-up to 0.1 kWh."""
    quant = (Decimal(int(wh)) / Decimal(1000)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    return float(quant)


def series_delta(index: int) -> int:
    return 7000 + (index * 37) % 2001


def series_wh(day: str) -> int:
    """Meter reading at local midnight of ``day``. Index 0 is 2025-10-01."""
    index = (date.fromisoformat(day) - SERIES_START).days
    total = SERIES_BASE
    for j in range(index):
        total += series_delta(j)
    return total


def _shift_month(year: int, month: int, delta: int) -> tuple[int, int]:
    idx = year * 12 + (month - 1) + delta
    shifted, month_index = divmod(idx, 12)
    return shifted, month_index + 1


def _pay(day: str, snap: dict) -> dict:
    return {"wh": snap["wh"], "t": snap["t"], "late": snap["late"], "date": day}


def oracle_month(year: int, month: int, today: date, snaps: dict) -> dict:
    """Paper §1.2 over plain snap dicts. Independent of app.energy_months."""
    start = date(year, month, 1)
    nxt = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    end_day = nxt - timedelta(days=1)
    start_key = start.isoformat()
    end_key = nxt.isoformat()
    today_key = today.isoformat()
    row = {
        "month": f"{year:04d}-{month:02d}",
        "start_day": start_key,
        "end_day": end_day.isoformat(),
        "days_in_month": (nxt - start).days,
        "days_covered": None,
        "status": "unknown",
        "reason": None,
        "snap_start": _pay(start_key, snaps[start_key]) if start_key in snaps else None,
        "snap_end": None,
        "wh": None,
        "kwh": None,
    }
    if end_key <= today_key:
        if end_key in snaps:
            row["snap_end"] = _pay(end_key, snaps[end_key])
        if start_key not in snaps:
            row["status"] = "unknown"
            row["reason"] = "missing snapshot"
            return row
        if end_key == today_key and end_key not in snaps:
            row["status"] = "pending"
            return row
        if end_key not in snaps:
            row["status"] = "unknown"
            row["reason"] = "missing snapshot"
            return row
        wh0 = snaps[start_key]["wh"]
        wh1 = snaps[end_key]["wh"]
        if wh1 < wh0:
            row["status"] = "unknown"
            row["reason"] = "counter decreased"
            return row
        wh = wh1 - wh0
        row["wh"] = wh
        row["kwh"] = kwh_oracle(wh)
        row["days_covered"] = (nxt - start).days
        late = bool(snaps[start_key]["late"]) or bool(snaps[end_key]["late"])
        row["status"] = "partial" if late else "ok"
        return row
    if start_key not in snaps and start_key == today_key:
        row["status"] = "pending"
        return row
    if start_key not in snaps:
        row["status"] = "unknown"
        row["reason"] = "missing snapshot"
        return row
    latest_key = max(key for key in snaps if start_key <= key <= today_key)
    row["snap_end"] = _pay(latest_key, snaps[latest_key])
    wh0 = snaps[start_key]["wh"]
    wh1 = snaps[latest_key]["wh"]
    if wh1 < wh0:
        row["status"] = "unknown"
        row["reason"] = "counter decreased"
        return row
    wh = wh1 - wh0
    row["wh"] = wh
    row["kwh"] = kwh_oracle(wh)
    row["days_covered"] = (date.fromisoformat(latest_key) - start).days
    row["status"] = "in_progress"
    return row


def oracle_body(as_of_t: float, snaps: dict, months: int) -> dict | None:
    as_of = datetime.fromtimestamp(float(as_of_t), TZ)
    today = as_of.date()
    today_key = today.isoformat()
    visible = {key: value for key, value in snaps.items() if key <= today_key}
    if not visible:
        return None
    keys = sorted(visible)
    rows = []
    for back in range(int(months) - 1, -1, -1):
        year, month = _shift_month(today.year, today.month, -back)
        rows.append(oracle_month(year, month, today, visible))
    totals = {name: 0 for name in TOTAL_KEYS}
    for row in rows:
        totals["months_" + row["status"]] += 1
    return {
        "schema_version": 1,
        "source": SOURCE,
        "tz": "Europe/Lisbon",
        "as_of": as_of.isoformat(timespec="seconds"),
        "as_of_t": round(float(as_of_t), 3),
        "today": today_key,
        "months_requested": int(months),
        "snapshots": {
            "count": len(keys),
            "first_day": keys[0],
            "last_day": keys[-1],
            "retention_days": 400,
        },
        "months": rows,
        "totals": totals,
    }


def _load_fixture() -> dict:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def _install(snaps: dict, as_of_t: float) -> None:
    """Seed snaps without the 400-day trim eating the start of the series."""
    et.set_wall_time_for_tests(lambda: EARLY)
    for day, snap in snaps.items():
        es.put_snap_for_tests(
            day,
            int(snap["wh"]),
            datetime.fromisoformat(snap["t"]).timestamp(),
            bool(snap["late"]),
        )
    et.set_wall_time_for_tests(lambda: float(as_of_t))


def _row(body: dict, month: str) -> dict:
    found = [row for row in body["months"] if row["month"] == month]
    assert len(found) == 1, month
    return found[0]


def _assert_shape(body: dict) -> None:
    assert set(body) == BODY_KEYS
    assert body["schema_version"] == 1
    assert body["source"] == SOURCE
    assert body["tz"] == "Europe/Lisbon"
    assert isinstance(body["as_of_t"], float)
    assert body["as_of_t"] == round(body["as_of_t"], 3)
    assert set(body["snapshots"]) == {"count", "first_day", "last_day", "retention_days"}
    assert body["snapshots"]["retention_days"] == es.RETENTION_DAYS == 400
    assert set(body["totals"]) == TOTAL_KEYS
    assert sum(body["totals"].values()) == len(body["months"]) == body["months_requested"]
    months = [row["month"] for row in body["months"]]
    assert months == sorted(months)
    json.dumps(body, allow_nan=False)
    for row in body["months"]:
        assert set(row) == ROW_KEYS
        assert isinstance(row["days_in_month"], int)
        if row["wh"] is None:
            assert row["kwh"] is None and row["days_covered"] is None
        else:
            assert isinstance(row["wh"], int) and row["wh"] >= 0
            assert isinstance(row["kwh"], float)
            assert row["kwh"] == kwh_oracle(row["wh"])
            assert isinstance(row["days_covered"], int)
            assert row["wh"] == row["snap_end"]["wh"] - row["snap_start"]["wh"]
            covered = (
                date.fromisoformat(row["snap_end"]["date"])
                - date.fromisoformat(row["snap_start"]["date"])
            ).days
            assert row["days_covered"] == covered
        for snap in (row["snap_start"], row["snap_end"]):
            if snap is not None:
                assert set(snap) == {"wh", "t", "late", "date"}
                assert isinstance(snap["wh"], int)
                assert isinstance(snap["late"], bool)
                assert isinstance(snap["t"], str)


def _get(client, months: int | None = None, params: dict | None = None, raw: str | None = None):
    if raw is not None:
        return client.get(PATH + raw, headers=H)
    if params is not None:
        return client.get(PATH, headers=H, params=params)
    if months is None:
        return client.get(PATH, headers=H)
    return client.get(f"{PATH}?months={months}", headers=H)


# --- A shape ------------------------------------------------------------------------------------------
def test_a_fixture_sha_and_formula():
    raw = FIXTURE.read_bytes()
    assert b"\r" not in raw
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA
    data = json.loads(raw)
    clean = data["clean_13m"]["snaps"]
    assert min(clean) == "2025-10-01" and max(clean) == "2026-11-09"
    assert len(clean) == 405
    for day, snap in clean.items():
        assert snap["wh"] == series_wh(day)
        assert snap["late"] is False
        assert 7000 <= series_delta(0) <= 9000
    # The step between consecutive days stays inside the paper's band.
    days = sorted(clean)
    for prev, nxt in zip(days, days[1:]):
        step = clean[nxt]["wh"] - clean[prev]["wh"]
        assert 7000 <= step <= 9000
    assert kwh_oracle(150) == 0.2
    assert kwh_oracle(50) == 0.1
    assert kwh_oracle(253000) == 253.0
    for name, scenario in data.items():
        if name == "empty":
            assert scenario["expect"] == {"status": 503, "detail": "no energy snapshots yet"}
            continue
        months = scenario["expect"]["months"]
        assert scenario["expect"]["body"] == oracle_body(
            scenario["as_of_t"], scenario["snaps"], months
        )


def test_a_clean_shape_and_lengths(client):
    scenario = _load_fixture()["clean_13m"]
    _install(scenario["snaps"], scenario["as_of_t"])
    body13 = _get(client, 13).json()
    assert _get(client, 13).status_code == 200
    _assert_shape(body13)
    assert body13 == oracle_body(scenario["as_of_t"], scenario["snaps"], 13)
    assert body13["as_of"] == "2026-11-09T12:00:00+00:00"
    assert body13["as_of_t"] == AS_OF
    assert body13["today"] == "2026-11-09"
    assert body13["months_requested"] == 13
    assert len(body13["months"]) == 13
    assert body13["months"][0]["month"] == "2025-11"
    assert body13["months"][-1]["month"] == "2026-11"
    assert body13["totals"] == {
        "months_ok": 12,
        "months_partial": 0,
        "months_unknown": 0,
        "months_pending": 0,
        "months_in_progress": 1,
    }
    assert all(row["status"] == "ok" for row in body13["months"][:-1])
    november = body13["months"][-1]
    assert november["status"] == "in_progress"
    assert november["days_in_month"] == 30
    assert november["days_covered"] == 8
    assert november["reason"] is None
    october = _row(body13, "2026-10")
    assert october["status"] == "ok"
    assert october["days_in_month"] == october["days_covered"] == 31
    assert body13["snapshots"] == {
        "count": 405,
        "first_day": "2025-10-01",
        "last_day": "2026-11-09",
        "retention_days": 400,
    }
    body1 = _get(client, 1).json()
    assert body1["months_requested"] == 1 and len(body1["months"]) == 1
    assert body1["months"][0]["month"] == "2026-11"
    default = _get(client).json()
    assert default["months_requested"] == 12 and len(default["months"]) == 12
    assert default["months"][0]["month"] == "2025-12"
    assert default["totals"]["months_ok"] == 11
    assert default["totals"]["months_in_progress"] == 1


def test_a_tenths_oracle_on_the_route(client):
    snaps = {
        "2026-10-01": {"wh": 10000, "t": "2026-10-01T00:00:04+01:00", "late": False},
        "2026-11-01": {"wh": 10150, "t": "2026-11-01T00:00:04+00:00", "late": False},
        "2026-11-09": {"wh": 10200, "t": "2026-11-09T00:00:04+00:00", "late": False},
    }
    _install(snaps, AS_OF)
    body = _get(client, 2).json()
    assert _row(body, "2026-10")["wh"] == 150
    assert _row(body, "2026-10")["kwh"] == 0.2
    assert _row(body, "2026-11")["wh"] == 50
    assert _row(body, "2026-11")["kwh"] == 0.1
    assert isinstance(_row(body, "2026-10")["kwh"], float)
    assert isinstance(_row(body, "2026-11")["kwh"], float)


def test_a_named_scenarios(client):
    data = _load_fixture()

    late = data["late_oct1"]
    _install(late["snaps"], late["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(late["as_of_t"], late["snaps"], 12)
    assert _row(body, "2026-09")["status"] == "partial"
    assert _row(body, "2026-10")["status"] == "partial"
    assert _row(body, "2026-09")["snap_end"]["late"] is True
    assert _row(body, "2026-10")["snap_start"]["late"] is True
    assert _row(body, "2026-11")["status"] == "in_progress"
    assert _row(body, "2026-09")["reason"] is None

    mc.reset_for_tests()
    gap = data["gap_jun1"]
    _install(gap["snaps"], gap["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(gap["as_of_t"], gap["snaps"], 12)
    for month in ("2026-05", "2026-06"):
        row = _row(body, month)
        assert row["status"] == "unknown"
        assert row["reason"] == "missing snapshot"
        assert row["wh"] is None and row["kwh"] is None and row["days_covered"] is None
    assert _row(body, "2026-05")["snap_end"] is None
    assert _row(body, "2026-05")["snap_start"] is not None
    assert _row(body, "2026-06")["snap_start"] is None

    mc.reset_for_tests()
    reset = data["reset_mar1"]
    _install(reset["snaps"], reset["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(reset["as_of_t"], reset["snaps"], 12)
    feb = _row(body, "2026-02")
    assert feb["status"] == "unknown"
    assert feb["reason"] == "counter decreased"
    assert feb["wh"] is None and feb["kwh"] is None and feb["days_covered"] is None
    assert feb["snap_end"]["wh"] < feb["snap_start"]["wh"]
    assert _row(body, "2026-03")["status"] == "ok"

    mc.reset_for_tests()
    future = data["future_dec1"]
    _install(future["snaps"], future["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(future["as_of_t"], future["snaps"], 12)
    assert body["snapshots"]["last_day"] == "2026-11-09"
    assert body["snapshots"]["count"] == 405
    assert "2026-12-01" not in json.dumps(body)
    assert "2026-12-01" in es.get_snapshots()

    mc.reset_for_tests()
    pending = data["pending_1st"]
    _install(pending["snaps"], pending["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(pending["as_of_t"], pending["snaps"], 12)
    assert body["today"] == "2026-11-01"
    assert body["as_of"] == "2026-11-01T00:00:05+00:00"
    assert body["totals"]["months_pending"] == 2
    for month in ("2026-10", "2026-11"):
        row = _row(body, month)
        assert row["status"] == "pending"
        assert row["reason"] is None
        assert row["wh"] is None and row["kwh"] is None and row["days_covered"] is None
        assert row["snap_end"] is None
    assert _row(body, "2026-10")["snap_start"] is not None
    assert _row(body, "2026-11")["snap_start"] is None

    mc.reset_for_tests()
    first = data["first_after_snap"]
    _install(first["snaps"], first["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(first["as_of_t"], first["snaps"], 12)
    assert body["as_of"] == "2026-11-01T00:30:00+00:00"
    assert _row(body, "2026-10")["status"] == "ok"
    nov = _row(body, "2026-11")
    assert nov["status"] == "in_progress"
    assert nov["wh"] == 0 and nov["kwh"] == 0.0 and nov["days_covered"] == 0
    assert isinstance(nov["kwh"], float)
    assert nov["snap_end"]["date"] == "2026-11-01"
    assert nov["snap_start"]["date"] == "2026-11-01"

    mc.reset_for_tests()
    missing = data["today_missing"]
    _install(missing["snaps"], missing["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(missing["as_of_t"], missing["snaps"], 12)
    nov = _row(body, "2026-11")
    assert nov["status"] == "in_progress"
    assert nov["snap_end"]["date"] == "2026-11-07"
    assert nov["days_covered"] == 6
    assert nov["wh"] == missing["snaps"]["2026-11-07"]["wh"] - missing["snaps"]["2026-11-01"]["wh"]

    mc.reset_for_tests()
    nov_gap = data["nov_start_missing"]
    _install(nov_gap["snaps"], nov_gap["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(nov_gap["as_of_t"], nov_gap["snaps"], 12)
    assert _row(body, "2026-10")["status"] == "unknown"
    assert _row(body, "2026-10")["reason"] == "missing snapshot"
    assert _row(body, "2026-10")["snap_end"] is None
    nov = _row(body, "2026-11")
    assert nov["status"] == "unknown"
    assert nov["reason"] == "missing snapshot"
    assert nov["snap_start"] is None and nov["snap_end"] is None
    assert "2026-11-02" in nov_gap["snaps"]

    mc.reset_for_tests()
    whole = data["whole_kwh"]
    _install(whole["snaps"], whole["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(whole["as_of_t"], whole["snaps"], 12)
    october = _row(body, "2026-10")
    assert october["wh"] == 253000
    assert october["kwh"] == 253.0
    assert isinstance(october["kwh"], float)

    mc.reset_for_tests()
    dst = data["dst_months"]
    _install(dst["snaps"], dst["as_of_t"])
    body = _get(client, 12).json()
    assert body == oracle_body(dst["as_of_t"], dst["snaps"], 12)
    march = _row(body, "2026-03")
    october = _row(body, "2026-10")
    assert march["days_in_month"] == 31 and october["days_in_month"] == 31
    assert march["status"] == "ok" and october["status"] == "ok"
    assert march["wh"] == dst["snaps"]["2026-04-01"]["wh"] - dst["snaps"]["2026-03-01"]["wh"]
    assert october["wh"] == dst["snaps"]["2026-11-01"]["wh"] - dst["snaps"]["2026-10-01"]["wh"]


def test_a_current_month_late_stays_in_progress_and_decrease(client):
    snaps = {
        "2026-11-01": {"wh": 5000, "t": "2026-11-01T00:00:04+00:00", "late": True},
        "2026-11-09": {"wh": 5600, "t": "2026-11-09T00:00:04+00:00", "late": True},
    }
    _install(snaps, AS_OF)
    nov = _row(_get(client, 1).json(), "2026-11")
    assert nov["status"] == "in_progress"
    assert nov["reason"] is None
    assert nov["snap_start"]["late"] is True and nov["snap_end"]["late"] is True
    assert nov["wh"] == 600

    mc.reset_for_tests()
    decreased = {
        "2026-11-01": {"wh": 9000, "t": "2026-11-01T00:00:04+00:00", "late": False},
        "2026-11-09": {"wh": 1000, "t": "2026-11-09T00:00:04+00:00", "late": False},
    }
    _install(decreased, AS_OF)
    nov = _row(_get(client, 1).json(), "2026-11")
    assert nov["status"] == "unknown"
    assert nov["reason"] == "counter decreased"
    assert nov["wh"] is None and nov["kwh"] is None and nov["days_covered"] is None
    assert nov["snap_end"]["wh"] < nov["snap_start"]["wh"]


def test_a_missing_start_beats_pending(client):
    """Past month: a missing start snap is unknown even when the end day is today."""
    _install(
        {"2026-09-01": {"wh": 100, "t": "2026-09-01T00:00:04+01:00", "late": False}},
        PENDING_AT,
    )
    october = _row(_get(client, 2).json(), "2026-10")
    assert october["status"] == "unknown"
    assert october["reason"] == "missing snapshot"


# --- B errors and ordering ----------------------------------------------------------------------------
def test_b_empty_and_zone_order(client, monkeypatch):
    empty = _load_fixture()["empty"]
    assert empty["snaps"] == {}
    r = _get(client, 12)
    assert r.status_code == 503
    assert r.json() == {"detail": "no energy snapshots yet"}

    monkeypatch.setenv("MAGNETO_TZ", "Nope/Nope")
    r = _get(client, 12)
    assert r.status_code == 503
    assert r.json() == {"detail": "timezone unavailable"}

    _install(_load_fixture()["clean_13m"]["snaps"], AS_OF)
    r = _get(client, 12)
    assert r.status_code == 503
    assert r.json() == {"detail": "timezone unavailable"}


def test_b_auth_and_precedence(client, monkeypatch):
    r = client.get(PATH)
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    assert r.json() == {"detail": "Missing or invalid Authorization header"}
    r = client.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    assert r.json() == {"detail": "Invalid token"}

    r = client.get(PATH + "?months=0")
    assert r.status_code == 401
    r = client.get(PATH + "?months=0", headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"

    monkeypatch.delenv("MAGNETO_API_TOKEN", raising=False)
    r = client.get(PATH + "?months=0", headers=H)
    assert r.status_code == 500
    assert r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}

    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_TZ", "Nope/Nope")
    r = client.get(PATH + "?months=0", headers=H)
    assert r.status_code == 422
    err = r.json()["detail"][0]
    assert err["loc"] == ["query", "months"]
    assert err["type"] == "greater_than_equal"


def test_b2_lax_parsing(client):
    _install({"2026-11-09": {"wh": 10, "t": "2026-11-09T00:00:04+00:00", "late": False}}, AS_OF)
    accepted = [
        ("?months=01", 1),
        ("?months=012", 12),
        ("?months=+12", 12),
        ("?months=1.0", 1),
        ("?months=3.00", 3),
        ("?months=1_2", 12),
        ("?months=2&months=5", 5),
    ]
    for raw, want in accepted:
        body = _get(client, raw=raw).json()
        assert body["months_requested"] == want, raw
        assert len(body["months"]) == want
    for value, want in ((" 12", 12), ("12 ", 12)):
        body = client.get(PATH, headers=H, params={"months": value}).json()
        assert body["months_requested"] == want
    rejected = [
        ("12abc", "int_parsing"),
        ("true", "int_parsing"),
        ("True", "int_parsing"),
        ("1.5", "int_parsing"),
        ("1e1", "int_parsing"),
        ("0x0c", "int_parsing"),
        ("", "int_parsing"),
        ("٣", "int_parsing"),
        ("0", "greater_than_equal"),
        ("-1", "greater_than_equal"),
        ("14", "less_than_equal"),
    ]
    for value, kind in rejected:
        r = client.get(PATH, headers=H, params={"months": value})
        assert r.status_code == 422, value
        err = r.json()["detail"][0]
        assert err["loc"] == ["query", "months"]
        assert err["type"] == kind, (value, err["type"])


def test_b_no_504_while_link_down(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install(_load_fixture()["clean_13m"]["snaps"], AS_OF)
    mc._link_down_since = 1.0
    r = _get(client, 3)
    assert r.status_code == 200, r.text
    assert "detail" not in r.json()


# --- C pins -------------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_c_version_paths_and_frozen_files(client):
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    assert client.get("/openapi.json").status_code == 401
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    assert client.post(PATH, headers=H).status_code == 405
    assert client.put(PATH, headers=H).status_code == 405
    assert client.delete(PATH, headers=H).status_code == 405
    writes = sorted(
        route.path
        for route in app.routes
        if getattr(route, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    sha = lambda rel: hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
    assert sha("app/mqtt_cache.py") == MQTT_CACHE_SHA
    assert sha("app/energy_snapshots.py") == SNAPSHOTS_SHA
    assert sha("app/bill_check.py") == BILL_CHECK_SHA
    assert sha("requirements.txt") == "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de"
    assert sha("requirements-dev.txt") == "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97"
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.11.0"' in pyproject
    module = (ROOT / "app/energy_months.py").read_bytes()
    assert b"\r" not in module
    module_text = module.decode("utf-8")
    assert _imported(module_text) <= {"datetime", "decimal", "app.energy_today"}
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    start = main.index("async def mystique_energy_months")
    end = main.index('\n@app.get("/telemetry/sabretooth/status")')
    route = main[start:end]
    for blob in (module_text, route):
        assert ".publish(" not in blob
        assert "aiomqtt" not in blob
        assert "open(" not in blob
        assert "save_state" not in blob
    assert _imported(route) <= {
        "app.energy_today",
        "app.energy_snapshots",
        "app.energy_months",
    }
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.64 — `GET /telemetry/mystique/energy/months` (0.117.0)" in readme
    prove = (ROOT / "docs/v164-prove-steps.md").read_text(encoding="utf-8")
    assert "MAIN_AFTER=e3feb10ca391399de9ccfad85108a00af025dec5" in prove
    assert "MONTHS_AFTER=54b5e98a29f19820fe87010b7b1129d8b77b93dc" in prove
    assert "HEAD_LIST_SHA=01bc527ad7a425a44fd8236a95b0cc1e4b793b292a48cf11224e54c54a85b4fd" in prove
    assert "PIN=e8af4045b6050f6f874a5ac5c36f98e1dbe35402" in prove
    assert "docs/v164-prove-steps.md" in readme


# --- D no side effects --------------------------------------------------------------------------------
def test_d_reads_do_not_touch_snapshots_or_state(client, tmp_path, monkeypatch):
    scenario = _load_fixture()["clean_13m"]
    _install(scenario["snaps"], scenario["as_of_t"])
    state = tmp_path / "state.json"
    state.write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    before_obj = es._snapshots
    before = {key: (snap.wh, snap.t, snap.late) for key, snap in es._snapshots.items()}
    flag = es._persist_requested
    mtime = state.stat().st_mtime_ns
    calls = {"clock": 0, "snaps": 0}
    real_snaps = es.get_snapshots

    def clock():
        calls["clock"] += 1
        return float(scenario["as_of_t"])

    def snaps():
        calls["snaps"] += 1
        return real_snaps()

    et.set_wall_time_for_tests(clock)
    monkeypatch.setattr(es, "get_snapshots", snaps)
    for _ in range(50):
        assert _get(client, 3).status_code == 200
    assert calls["clock"] == 50
    assert calls["snaps"] == 50
    assert es._snapshots is before_obj
    assert {key: (snap.wh, snap.t, snap.late) for key, snap in es._snapshots.items()} == before
    assert es._persist_requested is flag
    assert state.stat().st_mtime_ns == mtime
    assert state.read_text(encoding="utf-8") == "{}\n"


def test_d_builder_does_not_read_the_clock():
    from app import energy_months as em

    snapped = es.Snap(wh=10, t=AS_OF, late=False)

    def boom():
        raise AssertionError("builder read the clock")

    et.set_wall_time_for_tests(boom)
    body = em.build_months(
        {"2026-11-09": snapped}, now=AS_OF, tz=TZ, months=1
    )
    assert body is not None and body["months_requested"] == 1
    assert em.build_months({}, now=AS_OF, tz=TZ, months=1) is None


# --- E restore ----------------------------------------------------------------------------------------
def test_e_stale_state_salvages_the_same_rows(client, tmp_path, monkeypatch):
    scenario = _load_fixture()["clean_13m"]
    path = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(path))
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": time.time() - 25 * 3600,
                "energy_snapshots": scenario["snaps"],
            }
        ),
        encoding="utf-8",
    )
    et.set_wall_time_for_tests(lambda: EARLY)
    mc.reset_for_tests()
    mc.load_state_at_boot()
    et.set_wall_time_for_tests(lambda: scenario["as_of_t"])
    restored = _get(client, 13)
    assert restored.status_code == 200, restored.text
    mc.reset_for_tests()
    _install(scenario["snaps"], scenario["as_of_t"])
    direct = _get(client, 13)
    assert restored.json() == direct.json()


# --- F bill-check parity ------------------------------------------------------------------------------
def _bill(client, tmp_path, monkeypatch, start: str, end: str) -> dict:
    path = tmp_path / "bills.json"
    path.write_text(
        json.dumps(
            {
                "bills": [
                    {
                        "start": start,
                        "end": end,
                        "billed_kwh": 100,
                        "amount_due_eur": 40,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGNETO_BILLS_PATH", str(path))
    bc.reset_for_tests()
    response = client.get(BILL, headers=H)
    assert response.status_code == 200, response.text
    return response.json()["bills"][0]


def test_f_bill_parity(client, tmp_path, monkeypatch):
    data = _load_fixture()
    cases = (
        ("clean_13m", "2026-10-01", "2026-10-31", "2026-10", "ok"),
        ("late_oct1", "2026-10-01", "2026-10-31", "2026-10", "partial"),
        ("whole_kwh", "2026-10-01", "2026-10-31", "2026-10", "ok"),
    )
    for name, start, end, month, status in cases:
        mc.reset_for_tests()
        scenario = data[name]
        _install(scenario["snaps"], scenario["as_of_t"])
        bill = _bill(client, tmp_path, monkeypatch, start, end)
        row = _row(_get(client, 13).json(), month)
        assert bill["status"] == row["status"] == status
        assert float(bill["our_kwh"]) == row["kwh"]
        assert bill["snap_start"]["wh"] == row["snap_start"]["wh"]
        assert bill["snap_end_plus_1"]["wh"] == row["snap_end"]["wh"]
        if name == "whole_kwh":
            assert type(bill["our_kwh"]) is int and bill["our_kwh"] == 253
            assert type(row["kwh"]) is float and row["kwh"] == 253.0

    mc.reset_for_tests()
    pending = data["pending_1st"]
    _install(pending["snaps"], pending["as_of_t"])
    bill = _bill(client, tmp_path, monkeypatch, "2026-10-01", "2026-10-31")
    row = _row(_get(client, 12).json(), "2026-10")
    assert bill["status"] == row["status"] == "pending"

    mc.reset_for_tests()
    gap = data["gap_jun1"]
    _install(gap["snaps"], gap["as_of_t"])
    bill = _bill(client, tmp_path, monkeypatch, "2026-06-01", "2026-06-30")
    row = _row(_get(client, 12).json(), "2026-06")
    assert bill["status"] == row["status"] == "unknown"
    assert bill["reason"] == row["reason"] == "missing snapshot"


# --- G worker -----------------------------------------------------------------------------------------
def test_g_worker_midnight_snap_and_no_publish(client, monkeypatch):
    async def _until(pred, timeout=5.0):
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while not pred():
            if loop.time() > end:
                raise AssertionError("timeout waiting for worker")
            await asyncio.sleep(0.001)

    class _Clock:
        def __init__(self, epoch: float):
            self.t = epoch

        def __call__(self) -> float:
            return self.t

        def set(self, epoch: float) -> None:
            self.t = epoch

    def _lisbon(y, m, d, hh, mm, ss) -> float:
        return datetime(y, m, d, hh, mm, ss, tzinfo=TZ).timestamp()

    async def run():
        broker = FakeBroker()
        port = await broker.start()
        monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
        monkeypatch.setenv("MQTT_PORT", str(port))
        monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
        monkeypatch.delenv("MQTT_USER", raising=False)
        monkeypatch.delenv("MQTT_PASSWORD", raising=False)
        monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
        clock = _Clock(_lisbon(2026, 11, 1, 0, 2, 0))
        et.set_wall_time_for_tests(clock)
        stop = asyncio.Event()
        worker = asyncio.create_task(mc.mqtt_worker(stop))
        try:
            await asyncio.wait_for(broker.subscribed.wait(), 5)
            await _until(lambda: not mc._link_is_down())
            await broker.publish(mc.ENERGY_TOPIC, "5000000")
            await _until(lambda: es.get_snap("2026-11-01") is not None)
            clock.set(_lisbon(2026, 11, 1, 23, 50, 0))
            await broker.publish(mc.ENERGY_TOPIC, "5001000")
            await _until(lambda: es._last_live_wh == 5001000)
            clock.set(_lisbon(2026, 11, 2, 0, 5, 0))
            await broker.publish(mc.ENERGY_TOPIC, "5002000")
            await _until(lambda: es.get_snap("2026-11-02") is not None)
            return broker
        finally:
            stop.set()
            await broker.drop_clients()
            await asyncio.wait_for(worker, 5)
            await broker.stop()

    broker = asyncio.run(run())
    response = _get(client, 1)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["today"] == "2026-11-02"
    row = body["months"][0]
    assert row["month"] == "2026-11"
    assert row["status"] == "in_progress"
    assert row["snap_start"]["date"] == "2026-11-01"
    assert row["snap_end"]["date"] == "2026-11-02"
    assert row["wh"] == 2000
    assert row["days_covered"] == 1
    assert broker.counts["magneto-api"]["PUBLISH"] == 0
    assert broker.total("PUBLISH") == 0
    dumped = json.dumps(body)
    assert "192.168.68" not in dumped
