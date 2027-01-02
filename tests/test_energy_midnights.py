"""v1.83 - GET /telemetry/mystique/energy/midnights (paper /workspace/v183-api-readonly-pack/paper.md section 7).

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Every test here fails on main 78600ba9 (no route, no module, version 0.119.0).
"""
from __future__ import annotations

import ast
import hashlib
import os
from datetime import date, datetime, timedelta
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

from app import energy_snapshots as es
from app import energy_today as et
from app import mqtt_cache as mc
from app.main import app

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "dummy-v183-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/midnights"
MONTHS = "/telemetry/mystique/energy/months"
TZ = ZoneInfo("Europe/Lisbon")
AS_OF = 1796126400.0  # 2026-12-01T12:00:00+00:00 (Lisbon = UTC in winter)
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
MQTT_CACHE_SHA = "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148"
SNAPSHOTS_SHA = "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1"
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
BODY_KEYS = {"schema_version", "source", "tz", "as_of", "as_of_t", "today", "days_requested",
             "stored", "days", "totals"}
ROW_KEYS = {"date", "wh", "kwh", "t", "late"}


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


def _midnight(day: str, plus_s: float = 4.0) -> float:
    d = date.fromisoformat(day)
    return datetime(d.year, d.month, d.day, tzinfo=TZ).timestamp() + plus_s


def _install(snaps: dict[str, tuple[int, float, bool]], as_of: float = AS_OF) -> None:
    et.set_wall_time_for_tests(lambda: EARLY)
    for day, (wh, t, late) in snaps.items():
        es.put_snap_for_tests(day, wh, t, late)
    et.set_wall_time_for_tests(lambda: float(as_of))


def _get(client, days=None):
    return client.get(PATH, headers=H) if days is None else client.get(PATH, headers=H, params={"days": days})


# --- M1 shape -------------------------------------------------------------------------------------------
def test_m1_dense_rows_oldest_first(client):
    _install({
        "2026-11-27": (5_000_000, _midnight("2026-11-27"), False),
        "2026-11-29": (5_014_200, _midnight("2026-11-29", 600.0), True),
        "2026-12-01": (5_031_007, _midnight("2026-11-30", 86340.0), False),  # carried from 23:59 the day before
    })
    r = _get(client, 5)
    assert r.status_code == 200, r.text
    b = r.json()
    assert set(b) == BODY_KEYS
    assert b["schema_version"] == 1
    assert b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon"
    assert b["today"] == "2026-12-01"
    assert b["as_of"] == "2026-12-01T12:00:00+00:00" and b["as_of_t"] == AS_OF
    assert b["days_requested"] == 5
    assert b["stored"] == {"count": 3, "first_day": "2026-11-27", "last_day": "2026-12-01", "retention_days": 400}
    assert [row["date"] for row in b["days"]] == ["2026-11-27", "2026-11-28", "2026-11-29", "2026-11-30", "2026-12-01"]
    assert all(set(row) == ROW_KEYS for row in b["days"])
    assert b["days"][0] == {"date": "2026-11-27", "wh": 5_000_000, "kwh": 5000.0,
                            "t": "2026-11-27T00:00:04+00:00", "late": False}
    assert b["days"][1] == {"date": "2026-11-28", "wh": None, "kwh": None, "t": None, "late": None}
    assert b["days"][2]["late"] is True and b["days"][2]["kwh"] == 5014.2
    assert b["days"][4]["wh"] == 5_031_007 and b["days"][4]["kwh"] == 5031.007
    assert b["days"][4]["t"] == "2026-11-30T23:59:00+00:00"
    assert b["totals"] == {"present": 3, "missing": 2, "late": 1}


def test_m1_default_is_31_and_max_is_400(client):
    _install({"2026-12-01": (10, _midnight("2026-12-01"), False)})
    b = _get(client).json()
    assert b["days_requested"] == 31 and len(b["days"]) == 31
    assert b["days"][0]["date"] == "2026-11-01" and b["days"][-1]["date"] == "2026-12-01"
    b = _get(client, 400).json()
    assert len(b["days"]) == 400 and b["days"][-1]["date"] == "2026-12-01"
    assert b["days"][0]["date"] == (date(2026, 12, 1) - timedelta(days=399)).isoformat()


def test_m1_dst_days_are_calendar_days(client):
    # Fall-back shape check only: 2026-10-25 is 25 h long in Lisbon. At 01:00 GMT the UTC and local dates agree,
    # so this test alone does not pin "one row per local day"; the spring-forward and summer tests below do (Teca M-1).
    as_of = _midnight("2026-10-26", 3600.0)
    _install({d: (1000 + i, _midnight(d), False) for i, d in enumerate(["2026-10-24", "2026-10-25", "2026-10-26"])}, as_of)
    b = _get(client, 3).json()
    assert [row["date"] for row in b["days"]] == ["2026-10-24", "2026-10-25", "2026-10-26"]
    assert b["days"][0]["t"] == "2026-10-24T00:00:04+01:00"
    assert b["days"][2]["t"] == "2026-10-26T00:00:04+00:00"


def test_m1_dst_spring_forward_calendar_rows(client):
    # Teca M-1 (from teca/extra test_x_dst_spring_forward_calendar_rows): 2026-03-29 is 23 h long in Lisbon.
    # as_of 2026-03-30 00:30 WEST = 2026-03-29 23:30 UTC, so a UTC-date "today" or 86400 s steps give the wrong rows.
    days = ["2026-03-27", "2026-03-28", "2026-03-29", "2026-03-30"]
    _install({d: (100 + i, _midnight(d), False) for i, d in enumerate(days)}, _midnight("2026-03-30", 1800.0))
    b = _get(client, 4).json()
    assert b["today"] == "2026-03-30"
    assert b["as_of"] == "2026-03-30T00:30:00+01:00"
    assert [row["date"] for row in b["days"]] == days
    assert [row["wh"] for row in b["days"]] == [100, 101, 102, 103]
    assert b["days"][1]["t"] == "2026-03-28T00:00:04+00:00"
    assert b["days"][3]["t"] == "2026-03-30T00:00:04+01:00"


def test_m1_today_is_local_not_utc_in_summer(client):
    # Teca M-1 (from teca/extra test_x_today_is_local_not_utc_in_summer): 00:30 WEST is still the previous day in UTC.
    _install({"2026-07-01": (1, _midnight("2026-07-01"), False), "2026-07-02": (2, _midnight("2026-07-02"), False)},
             _midnight("2026-07-02", 1800.0))
    b = _get(client, 2).json()
    assert b["today"] == "2026-07-02"
    assert [row["date"] for row in b["days"]] == ["2026-07-01", "2026-07-02"]
    assert b["days"][-1]["wh"] == 2
    assert b["as_of"] == "2026-07-02T00:30:00+01:00"


def test_m1_wh_is_int_and_tz_follows_magneto_tz(client, monkeypatch):
    # Teca N-2: wh must be a JSON integer (not 5000000.0), and tz must come from MAGNETO_TZ, not a literal.
    _install({"2026-11-30": (5_000_000, _midnight("2026-11-30"), False), "2026-12-01": (5_000_123, _midnight("2026-12-01"), True)})
    b = _get(client, 3).json()
    present = [row for row in b["days"] if row["wh"] is not None]
    assert len(present) == 2 and all(type(row["wh"]) is int for row in present)
    monkeypatch.setenv("MAGNETO_TZ", "UTC")
    b = _get(client, 2).json()
    assert b["tz"] == "UTC"
    assert b["today"] == "2026-12-01" and b["as_of"] == "2026-12-01T12:00:00+00:00"
    assert b["days"][-1]["t"] == "2026-12-01T00:00:04+00:00"
    assert type(b["days"][-1]["wh"]) is int and b["days"][-1]["wh"] == 5_000_123


# --- M2 future keys ------------------------------------------------------------------------------------
def test_m2_future_keys_hidden_not_deleted(client):
    _install({
        "2026-11-30": (100, _midnight("2026-11-30"), False),
        "2026-12-05": (999, _midnight("2026-12-05"), False),
    })
    b = _get(client, 3).json()
    assert b["stored"]["count"] == 1 and b["stored"]["last_day"] == "2026-11-30"
    assert "2026-12-05" not in [row["date"] for row in b["days"]]
    assert "2026-12-05" in es.get_snapshots()


# --- M3 empty / cold start / zone ----------------------------------------------------------------------
def test_m3_empty_only_future_and_zone_order(client, monkeypatch):
    et.set_wall_time_for_tests(lambda: AS_OF)
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    monkeypatch.setenv("MAGNETO_TZ", "Nope/Nope")  # zone is checked before emptiness (same order as /energy/months)
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    _install({"2026-12-09": (1, _midnight("2026-12-09"), False)})
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-11-30": (1, _midnight("2026-11-30"), False)})
    assert _get(client).status_code == 200
    monkeypatch.setenv("MAGNETO_TZ", "Nope/Nope")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}


def test_m3_window_with_no_snapshot_is_200_all_missing(client):
    _install({"2026-10-01": (1, _midnight("2026-10-01"), False)})
    b = _get(client, 7).json()
    assert b["totals"] == {"present": 0, "missing": 7, "late": 0}
    assert all(row["wh"] is None for row in b["days"])


# --- M4 auth and params -------------------------------------------------------------------------------
def test_m4_auth_and_precedence(client, monkeypatch):
    _install({"2026-11-30": (1, _midnight("2026-11-30"), False)})
    r = client.get(PATH)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = client.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401 and r.json() == {"detail": "Invalid token"}
    assert client.get(PATH + "?days=0").status_code == 401
    monkeypatch.delenv("MAGNETO_API_TOKEN", raising=False)
    r = client.get(PATH + "?days=0", headers=H)
    assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    for value, kind in (("0", "greater_than_equal"), ("401", "less_than_equal"), ("x", "int_parsing")):
        r = client.get(PATH, headers=H, params={"days": value})
        assert r.status_code == 422, value
        err = r.json()["detail"][0]
        assert err["loc"] == ["query", "days"] and err["type"] == kind


def test_m4_no_504_while_link_down(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install({"2026-11-30": (1, _midnight("2026-11-30"), False)})
    mc._link_down_since = 1.0
    r = _get(client, 3)
    assert r.status_code == 200, r.text


# --- M5 no side effects ---------------------------------------------------------------------------------
def test_m5_reads_change_nothing(client, tmp_path, monkeypatch):
    _install({"2026-11-30": (7, _midnight("2026-11-30"), False), "2026-12-01": (9, _midnight("2026-12-01"), True)})
    es._persist_requested = False
    state = tmp_path / "state.json"
    state.write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(state))
    before_obj = es._snapshots
    before = {k: (s.wh, s.t, s.late) for k, s in es._snapshots.items()}
    mtime = state.stat().st_mtime_ns
    calls = {"clock": 0}

    def clock():
        calls["clock"] += 1
        return AS_OF

    et.set_wall_time_for_tests(clock)
    for _ in range(50):
        assert _get(client, 400).status_code == 200
    assert calls["clock"] == 50
    assert es._snapshots is before_obj
    assert {k: (s.wh, s.t, s.late) for k, s in es._snapshots.items()} == before
    assert es._persist_requested is False
    assert state.stat().st_mtime_ns == mtime and state.read_text(encoding="utf-8") == "{}\n"


def test_m5_builder_does_not_read_the_clock():
    from app import energy_midnights as em

    def boom():
        raise AssertionError("builder read the clock")

    et.set_wall_time_for_tests(boom)
    snap = es.Snap(wh=10, t=_midnight("2026-12-01"), late=False)
    assert em.build_midnights({"2026-12-01": snap}, now=AS_OF, tz=TZ, days=1)["days"][0]["wh"] == 10
    assert em.build_midnights({}, now=AS_OF, tz=TZ, days=1) is None


# --- M6 parity with /energy/months ------------------------------------------------------------------------
def test_m6_same_reading_as_months_snap_start(client):
    _install({"2026-11-01": (4_000_000, _midnight("2026-11-01", 12.0), False),
              "2026-12-01": (4_250_000, _midnight("2026-12-01", 900.0), True)})
    body = _get(client, 31).json()
    mid = {row["date"]: row for row in body["days"]}
    mbody = client.get(MONTHS, headers=H, params={"months": 2}).json()
    assert body["stored"] == mbody["snapshots"]  # same visible key set as /energy/months
    months = mbody["months"]
    nov = [m for m in months if m["month"] == "2026-11"][0]
    dec = [m for m in months if m["month"] == "2026-12"][0]
    for row, snap in ((mid["2026-11-01"], nov["snap_start"]), (mid["2026-12-01"], dec["snap_start"])):
        assert {"wh": row["wh"], "t": row["t"], "late": row["late"], "date": row["date"]} == snap


# --- M7 pins ----------------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_m7_version_paths_get_only_and_frozen_files(client):
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    for verb in (client.post, client.put, client.delete, client.patch):
        assert verb(PATH, headers=H).status_code == 405
    writes = sorted(r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    sha = lambda rel: hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
    assert sha("app/mqtt_cache.py") == MQTT_CACHE_SHA
    assert sha("app/energy_snapshots.py") == SNAPSHOTS_SHA
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    module = (ROOT / "app/energy_midnights.py").read_bytes()
    assert b"\r" not in module
    text = module.decode("utf-8")
    assert _imported(text) <= {"datetime", "app.energy_today"}
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_energy_midnights"):main.index('\n@app.get("/telemetry/mystique/energy/months")')]
    for blob in (text, route):
        for bad in (".publish(", "aiomqtt", "open(", "save_state", "subscribe"):
            assert bad not in blob, bad
    assert _imported(route) <= {"app.energy_today", "app.energy_snapshots", "app.energy_midnights"}
