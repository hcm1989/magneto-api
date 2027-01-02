"""v1.89 - GET /telemetry/mystique/energy/window (paper /workspace/v189-api-window-kwh/pr/paper-r2.md section 7).

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Every test here fails on main eda9646e (no route, no module, version 0.121.0).
The window is the local days start..end inclusive; its readings are the snapshots of start and end + 1.
"""
from __future__ import annotations

import ast
import hashlib
import os
from datetime import date, datetime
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

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "dummy-v189-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/window"
LISBON = ZoneInfo("Europe/Lisbon")
AS_OF = 1796126400.0  # 2026-12-01T12:00:00+00:00 (Lisbon = UTC in winter); today 2026-12-01
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
SHAS = {
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/bill_check.py": "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a",
    "app/energy_cost.py": "80cec9775874f7d26ef9bce49268a737d66be52f17f18d17a89e84f94c7b9841",
    "app/energy_midnights.py": "14d707fb18a3381bf3e3cd11a6ba467a405da1d46320aee372108c130801b02c",
    "app/energy_months_cost.py": "9e98a340d2e58a92452d2e27cf89ca56924618c39d4d5108070183ddd09a6761",
    "app/energy_today.py": "1deac6c68535a2ec3df88ca2bb8b6fce24b77bf884b472b5dbae18c3a0dda078",
    "app/auth.py": "d89d4dd8d24ed09b5d58960826e8ec40cd05d977d357294f9be056fbcfa5c833",
}
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
BODY_KEYS = {"schema_version", "source", "tz", "as_of", "as_of_t", "today", "start", "end", "days", "status",
             "reason", "snap_start", "snap_end", "late", "wh", "kwh", "snapshots"}
SNAP_KEYS = {"date", "wh", "t", "late"}

# Nov 2026 (30 days) with distinct readings on Nov 10, 11 and 30, so an off-by-one boundary shows.
NOV = {
    "2026-11-01": (5_000_000, False),
    "2026-11-10": (5_050_000, False),
    "2026-11-11": (5_056_000, False),
    "2026-11-30": (5_170_000, False),
    "2026-12-01": (5_175_000, False),
}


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


def _midnight(day: str, plus_s: float = 4.0, tz: ZoneInfo = LISBON) -> float:
    d = date.fromisoformat(day)
    return datetime(d.year, d.month, d.day, tzinfo=tz).timestamp() + plus_s


def _install(snaps: dict[str, tuple[int, bool]], as_of: float = AS_OF, tz: ZoneInfo = LISBON) -> None:
    et.set_wall_time_for_tests(lambda: EARLY)
    for day, (wh, late) in snaps.items():
        es.put_snap_for_tests(day, wh, _midnight(day, tz=tz), late)
    et.set_wall_time_for_tests(lambda: float(as_of))


def _get(client, start=None, end=None, headers=H):
    params = {}
    if start is not None:
        params["start"] = start
    if end is not None:
        params["end"] = end
    return client.get(PATH, headers=headers, params=params)


def _ok(client, start, end):
    r = _get(client, start, end)
    assert r.status_code == 200, r.text
    return r.json()


# --- W1 shape and query validation -----------------------------------------------------------------------------
def test_w1_shape(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert set(b) == BODY_KEYS
    assert b["schema_version"] == 1 and b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-12-01" and b["as_of"] == "2026-12-01T12:00:00+00:00"
    assert b["as_of_t"] == AS_OF
    assert set(b["snap_start"]) == SNAP_KEYS and set(b["snap_end"]) == SNAP_KEYS
    assert b["snapshots"] == {"count": 5, "first_day": "2026-11-01", "last_day": "2026-12-01", "retention_days": 400}
    assert isinstance(b["wh"], int) and isinstance(b["kwh"], float) and isinstance(b["late"], bool)


@pytest.mark.parametrize("start,end,detail", [
    ("2026-02-30", "2026-03-01", "bad date"),
    ("2026-11-01", "2026-13-01", "bad date"),
    ("2019-12-31", "2020-01-05", "date out of bounds"),
    ("2100-12-01", "2101-01-01", "date out of bounds"),
    ("2101-01-05", "2100-12-31", "date out of bounds"),  # N-81: start > DATE_MAX (crossed), not "end before start"
    ("2020-01-05", "2019-12-31", "date out of bounds"),  # N-81: end < DATE_MIN (crossed), not "end before start"
    ("2026-11-02", "2026-11-01", "end before start"),
    ("2025-10-26", "2026-11-30", "period too long"),  # 400 + 1 days
])
def test_w1_semantic_422_uses_bill_check_reasons(client, start, end, detail):
    _install(NOV)
    r = _get(client, start, end)
    assert r.status_code == 422, r.text
    assert r.json() == {"detail": detail}


@pytest.mark.parametrize("params", [
    {}, {"start": "2026-11-01"}, {"end": "2026-11-30"}, {"start": "2026-11-1", "end": "2026-11-30"},
    {"start": "2026-11-01", "end": "20261130"}, {"start": "", "end": "2026-11-30"},
    {"start": "2026-11-01T00:00", "end": "2026-11-30"},
    {"start": "\u0662\u0660\u0662\u0666-11-01", "end": "2026-11-30"},  # N-83: Arabic-Indic digits are not [0-9]
])
def test_w1_missing_or_malformed_is_fastapi_422(client, params):
    _install(NOV)
    r = client.get(PATH, headers=H, params=params)
    assert r.status_code == 422, r.text
    assert isinstance(r.json()["detail"], list)


def test_w1_bounds_are_inclusive_400_days_and_one_day(client):
    _install(NOV)
    assert _ok(client, "2025-10-27", "2026-11-30")["days"] == 400  # exactly 400 days is allowed
    assert _ok(client, "2026-11-10", "2026-11-10")["days"] == 1  # start == end is one day
    assert _get(client, "2020-01-01", "2020-01-01").status_code == 200  # DATE_MIN itself
    assert _get(client, "2100-12-31", "2100-12-31").status_code == 200  # DATE_MAX itself (end + 1 is 2101-01-01)


# --- W2 happy path, inclusive end, rounding, bill-check parity ---------------------------------------------------
def test_w2_month_window_uses_start_and_end_plus_one(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "ok" and b["reason"] is None and b["late"] is False
    assert b["days"] == 30 and b["wh"] == 175_000 and b["kwh"] == 175.0
    assert b["snap_start"]["date"] == "2026-11-01" and b["snap_start"]["wh"] == 5_000_000
    assert b["snap_end"]["date"] == "2026-12-01" and b["snap_end"]["wh"] == 5_175_000  # end + 1, not end (5_170_000)
    assert b["snap_start"]["t"] == "2026-11-01T00:00:04+00:00"


def test_w2_single_day_window_is_end_inclusive(client):
    _install(NOV)
    b = _ok(client, "2026-11-10", "2026-11-10")
    assert b["status"] == "ok" and b["days"] == 1 and b["wh"] == 6_000 and b["kwh"] == 6.0
    assert (b["snap_start"]["date"], b["snap_end"]["date"]) == ("2026-11-10", "2026-11-11")


def test_w2_interior_gaps_do_not_matter(client):
    # Only Nov 1 and Dec 1 matter for Nov; the store has no Nov 2..9 and that is fine (cumulative counter).
    _install({"2026-11-01": (1_000, False), "2026-12-01": (31_000, False)})
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "ok" and b["kwh"] == 30.0


def test_w2_kwh_is_tenths_half_up_from_exact_wh(client):
    _install({"2026-11-01": (1_000_000, False), "2026-11-02": (1_012_250, False), "2026-11-03": (1_012_299, False)})
    b = _ok(client, "2026-11-01", "2026-11-01")
    assert b["wh"] == 12_250 and b["kwh"] == 12.3  # half-up; half-even would give 12.2
    assert round(12.25, 1) == 12.2  # the float rule this must not use
    b2 = _ok(client, "2026-11-02", "2026-11-02")
    assert b2["wh"] == 49 and b2["kwh"] == 0.0  # 49 Wh rounds to 0.0 kWh but wh keeps the exact delta


def test_w2_equals_bill_check_for_the_same_period(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    row = bc.evaluate_bill({"start": "2026-11-01", "end": "2026-11-30", "billed_kwh": 170, "amount_due_eur": 40},
                           date(2026, 12, 1))
    assert row["status"] == b["status"] == "ok"
    assert row["days"] == b["days"] and row["our_kwh"] == b["kwh"]
    assert row["snap_start"] == b["snap_start"] and row["snap_end_plus_1"] == b["snap_end"]


def test_w2_zero_kwh_window_is_ok_not_null(client):
    _install({"2026-11-01": (5_000, False), "2026-11-02": (5_000, False)})
    b = _ok(client, "2026-11-01", "2026-11-01")
    assert b["status"] == "ok" and b["wh"] == 0 and b["kwh"] == 0.0


# --- W3 empty, partial windows, stale ---------------------------------------------------------------------------
def test_w3_empty_store_is_503(client):
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}


def test_w3_future_only_store_is_empty(client):
    _install({"2026-12-05": (1, False)})  # local future at AS_OF: stored but hidden
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}


def test_w3_future_keys_are_not_counted_in_snapshots(client):
    # N-82: a future-dated key stays stored but is excluded from count, first_day and last_day.
    _install({"2026-11-01": (5_000_000, False), "2026-12-01": (5_175_000, False), "2026-12-05": (9_999_999, False)})
    assert "2026-12-05" in es.get_snapshots()
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["snapshots"]["count"] == 2
    assert b["snapshots"]["first_day"] == "2026-11-01" and b["snapshots"]["last_day"] == "2026-12-01"
    assert b["status"] == "ok" and b["kwh"] == 175.0


def test_w3_start_before_history_is_unknown_missing(client):
    _install(NOV)
    b = _ok(client, "2026-10-15", "2026-11-30")
    assert b["status"] == "unknown" and b["reason"] == "missing snapshot"
    assert b["snap_start"] is None and b["snap_end"]["wh"] == 5_175_000
    assert b["wh"] is None and b["kwh"] is None
    # Still unknown, not pending, when the end is open too: the start reading can never arrive (bill-check order).
    open_end = _ok(client, "2026-10-15", "2026-12-31")
    assert open_end["status"] == "unknown" and open_end["reason"] == "missing snapshot"
    row = bc.evaluate_bill({"start": "2026-10-15", "end": "2026-12-31", "billed_kwh": 1, "amount_due_eur": 1},
                           date(2026, 12, 1))
    assert row["status"] == "unknown" and row["reason"] == "missing snapshot"


def test_w3_missing_end_plus_one_in_the_past_is_unknown(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-14")  # Nov 15 not stored, and Nov 15 < today
    assert b["status"] == "unknown" and b["reason"] == "missing snapshot"
    assert b["snap_end"] is None and b["kwh"] is None


def test_w3_end_yesterday_waits_for_todays_snapshot(client):
    _install({k: v for k, v in NOV.items() if k != "2026-12-01"})
    b = _ok(client, "2026-11-01", "2026-11-30")  # end + 1 == today, not stored yet
    assert b["status"] == "pending" and b["reason"] is None and b["kwh"] is None and b["snap_end"] is None
    es.put_snap_for_tests("2026-12-01", 5_175_000, _midnight("2026-12-01"), False)
    b2 = _ok(client, "2026-11-01", "2026-11-30")
    assert b2["status"] == "ok" and b2["kwh"] == 175.0


def test_w3_window_ending_today_or_later_is_pending(client):
    _install(NOV)
    for start, end in (("2026-11-01", "2026-12-01"), ("2026-11-01", "2026-12-31"), ("2026-12-01", "2026-12-01"),
                       ("2026-12-02", "2026-12-09")):
        b = _ok(client, start, end)
        assert b["status"] == "pending" and b["reason"] is None, (start, end)
        assert b["wh"] is None and b["kwh"] is None and b["snap_end"] is None, (start, end)
    assert _ok(client, "2026-11-01", "2026-12-01")["snap_start"]["wh"] == 5_000_000  # start reading still shown


def test_w3_start_today_without_snapshot_is_pending(client):
    _install({"2026-11-01": (5_000_000, False)})
    b = _ok(client, "2026-12-01", "2026-12-01")
    assert b["status"] == "pending" and b["snap_start"] is None


def test_w3_late_boundary_is_partial_with_kwh(client):
    _install({"2026-11-01": (5_000_000, True), "2026-11-02": (5_005_000, False), "2026-11-03": (5_011_000, True)})
    a = _ok(client, "2026-11-01", "2026-11-01")
    assert a["status"] == "partial" and a["late"] is True and a["kwh"] == 5.0 and a["snap_start"]["late"] is True
    b = _ok(client, "2026-11-02", "2026-11-02")
    assert b["status"] == "partial" and b["late"] is True and b["snap_end"]["late"] is True
    c = _ok(client, "2026-11-01", "2026-11-02")
    assert c["status"] == "partial" and c["kwh"] == 11.0


def test_w3_stale_store_shows_last_day_and_never_invents_a_close(client):
    _install({"2026-11-01": (5_000_000, False), "2026-11-20": (5_100_000, False)})  # nothing after Nov 20
    b = _ok(client, "2026-11-01", "2026-11-25")
    assert b["status"] == "unknown" and b["reason"] == "missing snapshot" and b["kwh"] is None
    assert b["snapshots"]["last_day"] == "2026-11-20" and b["today"] == "2026-12-01"
    assert _ok(client, "2026-11-01", "2026-11-19")["kwh"] == 100.0


# --- W4 counter reset / rollover ---------------------------------------------------------------------------------
def test_w4_boundary_decrease_is_unknown(client):
    _install({"2026-11-01": (5_000_000, False), "2026-11-02": (40, False)})  # reset or register rollover
    b = _ok(client, "2026-11-01", "2026-11-01")
    assert b["status"] == "unknown" and b["reason"] == "counter decreased"
    assert b["wh"] is None and b["kwh"] is None
    assert b["snap_start"]["wh"] == 5_000_000 and b["snap_end"]["wh"] == 40


def test_w4_interior_reset_is_unknown_even_when_the_end_is_higher(client):
    # Reset on Nov 10, then the counter climbs past the start reading by Dec 1. The boundary delta (2 kWh) is false.
    _install({"2026-11-01": (100_000, False), "2026-11-10": (1_000, False), "2026-12-01": (102_000, False)})
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "unknown" and b["reason"] == "counter decreased" and b["kwh"] is None
    # /energy/bill-check compares boundaries only and would report 2.0 kWh for the same period (documented divergence).
    row = bc.evaluate_bill({"start": "2026-11-01", "end": "2026-11-30", "billed_kwh": 2, "amount_due_eur": 1},
                           date(2026, 12, 1))
    assert row["our_kwh"] == 2


def test_w4_reset_inside_a_stored_gap_is_not_seen(client):
    # N-80 (documented behaviour): with no stored interior snapshot there is no pair to compare, so a reset during the gap
    # is invisible and the window reports the boundary delta. Teca t9: start 100 000 Wh, end 102 000 Wh -> ok 2.0 kWh.
    _install({"2026-11-01": (100_000, False), "2026-12-01": (102_000, False)})
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "ok" and b["reason"] is None and b["wh"] == 2_000 and b["kwh"] == 2.0
    es.put_snap_for_tests("2026-11-10", 1_000, _midnight("2026-11-10"), False)  # the same reset, now stored
    assert _ok(client, "2026-11-01", "2026-11-30")["reason"] == "counter decreased"


def test_w4_reset_outside_the_window_does_not_matter(client):
    _install({"2026-11-01": (100_000, False), "2026-11-10": (1_000, False), "2026-11-11": (3_000, False),
              "2026-11-20": (21_000, False)})
    b = _ok(client, "2026-11-11", "2026-11-19")
    assert b["status"] == "ok" and b["kwh"] == 18.0


# --- W5 DST, time zones, midnight edges --------------------------------------------------------------------------
@pytest.mark.parametrize("name,day,nxt,off0,off1", [
    ("Europe/Lisbon", "2026-03-29", "2026-03-30", "+00:00", "+01:00"),  # 23 h day
    ("Europe/Lisbon", "2026-10-25", "2026-10-26", "+01:00", "+00:00"),  # 25 h day
    ("America/Los_Angeles", "2026-03-08", "2026-03-09", "-08:00", "-07:00"),
    ("America/Los_Angeles", "2026-11-01", "2026-11-02", "-07:00", "-08:00"),
])
def test_w5_dst_day_is_one_calendar_day(client, monkeypatch, name, day, nxt, off0, off1):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    _install({day: (2_000_000, False), nxt: (2_009_100, False)}, tz=tz)
    b = _ok(client, day, day)
    assert b["status"] == "ok" and b["days"] == 1 and b["wh"] == 9_100 and b["kwh"] == 9.1
    assert b["snap_start"]["t"].endswith(off0) and b["snap_end"]["t"].endswith(off1)
    assert b["tz"] == name


TZ_AS_OF = 1796094000.0  # 2026-12-01T03:00:00+00:00: Lisbon/UTC Dec 1 03:00, Los Angeles Nov 30 19:00


@pytest.mark.parametrize("name,today,status", [
    ("UTC", "2026-12-01", "ok"),
    ("Europe/Lisbon", "2026-12-01", "ok"),
    ("America/Los_Angeles", "2026-11-30", "pending"),
])
def test_w5_tz_cells(client, monkeypatch, name, today, status):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    _install({"2026-11-01": (5_000_000, False), "2026-11-30": (5_120_000, False), "2026-12-01": (5_125_000, False)},
             as_of=TZ_AS_OF, tz=tz)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["today"] == today and b["status"] == status
    if status == "ok":
        assert b["kwh"] == 125.0
    else:  # Dec 1 is the local future in Los Angeles: hidden, so the window is still open
        assert b["snap_end"] is None and b["snapshots"]["last_day"] == "2026-11-30"
    assert _ok(client, "2026-11-01", "2026-11-29")["kwh"] == 120.0  # closed in every zone


def test_w5_midnight_edge_one_second_either_side(client):
    snaps = {"2026-11-01": (5_000_000, False), "2026-12-01": (5_175_000, False)}
    midnight = 1796083200.0  # 2026-12-01T00:00:00+00:00 = Lisbon midnight
    _install(snaps, as_of=midnight - 1.0)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["today"] == "2026-11-30" and b["status"] == "pending"  # Dec 1 snapshot is still the local future
    et.set_wall_time_for_tests(lambda: midnight)
    b2 = _ok(client, "2026-11-01", "2026-11-30")
    assert b2["today"] == "2026-12-01" and b2["status"] == "ok" and b2["kwh"] == 175.0


# --- W6 auth, precedence, 404, no 504 (no timeout path) -----------------------------------------------------------
def test_w6_auth_and_precedence(client, monkeypatch):
    _install(NOV)
    assert _get(client, "2026-11-01", "2026-11-30", headers={}).status_code == 401
    r = _get(client, "2026-11-01", "2026-11-30", headers={"Authorization": "Bearer wrong-dummy"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert client.get(PATH).status_code == 401  # 401 before the missing-parameter 422
    assert _get(client, "2026-11-02", "2026-11-01", headers={}).status_code == 401  # before the semantic 422
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    assert _get(client, "2026-11-01", "2026-11-30").status_code == 500
    assert client.get(PATH, headers=H).status_code == 500  # 500 before 422


def test_w6_zone_error_precedes_empty_and_follows_422(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    assert _get(client, "2026-11-02", "2026-11-01").status_code == 422  # 422 before 503


def test_w6_neighbour_paths_are_404(client):
    _install(NOV)
    assert _get(client, "2026-11-01", "2026-11-30").status_code == 200  # the real path answers, so the 404s mean something
    for p in (PATH + "s", PATH + "/kwh", "/telemetry/mystique/window"):
        assert client.get(p, headers=H, params={"start": "2026-11-01", "end": "2026-11-30"}).status_code == 404, p


def test_w6_no_504_while_link_down_or_without_live_energy(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install(NOV)
    mc._link_down_since = 1.0  # link down far past the grace
    assert mc.get_last_energy_wh() is None
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 200, r.text


def test_w6_route_has_no_wait_to_time_out():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_window_kwh"):main.index('\n@app.get("/telemetry/mystique/energy/months/cost")')]
    for bad in ("await", "sleep", "wait_for", "timeout", "_require_link", "httpx", "requests"):
        assert bad not in route, bad


def test_w6_one_read_of_the_store_and_the_clock(client, monkeypatch):
    # Linearizable body: one copy of the map and one clock read per request.
    _install(NOV)
    calls = {"snaps": 0, "clock": 0}
    real_snaps = es.get_snapshots

    def counted_snaps():
        calls["snaps"] += 1
        return real_snaps()

    et.set_wall_time_for_tests(lambda: (calls.__setitem__("clock", calls["clock"] + 1), AS_OF)[1])
    monkeypatch.setattr(es, "get_snapshots", counted_snaps)
    assert _get(client, "2026-11-01", "2026-11-30").status_code == 200
    assert calls == {"snaps": 1, "clock": 1}


# --- W7 read-only ---------------------------------------------------------------------------------------------------
def test_w7_read_only(client):
    _install(NOV)
    before = es.get_snapshots()
    es.consume_persist_request()
    for _ in range(3):
        assert _get(client, "2026-11-01", "2026-11-30").status_code == 200
    assert es.get_snapshots() == before
    assert es.consume_persist_request() is False
    for verb in (client.post, client.put, client.delete, client.patch):
        assert verb(PATH, headers=H).status_code == 405


# --- W8 pins --------------------------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_w8_version_paths_get_only_and_frozen_files(client):
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    assert [p for p in spec["paths"] if "{" in p] == ["/control/sabretooth/relays/{rid}"]
    params = {p["name"]: p.get("required", False) for p in spec["paths"][PATH]["get"]["parameters"]}
    assert params == {"start": True, "end": True, "authorization": False}
    for p in spec["paths"][PATH]["get"]["parameters"]:
        if p["name"] in ("start", "end"):
            assert p["schema"]["pattern"] == "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"  # N-83: ASCII digits only
    writes = sorted(r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    for rel, want in SHAS.items():
        assert hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == want, rel
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_w8_module_and_route_are_pure_reads():
    module = (ROOT / "app/energy_window.py").read_bytes()
    assert b"\r" not in module
    text = module.decode("utf-8")
    assert _imported(text) <= {"datetime", "app.bill_check", "app.energy_today"}
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_window_kwh"):main.index('\n@app.get("/telemetry/mystique/energy/months/cost")')]
    for blob in (text, route):
        for bad in (".publish(", "aiomqtt", "open(", "save_state", "subscribe", "time.time", "datetime.now",
                    "load_bills_file", "bills_path"):
            assert bad not in blob, bad
    assert _imported(route) <= {"app.energy_today", "app.energy_snapshots", "app.energy_window"}
    # route order: before months/cost, midnights and months, so their source-slice tests keep their slices
    assert main.index(f'@app.get("{PATH}")') < main.index('@app.get("/telemetry/mystique/energy/months/cost")')
    for other in ("mystique_energy_months", "mystique_energy_midnights", "mystique_months_cost"):
        assert not "mystique_window_kwh".startswith(other) and not other.startswith("mystique_window_kwh")


def test_w8_date_rules_are_the_bill_check_objects():
    from app import energy_window as ew
    assert ew.DATE_MIN is bc.DATE_MIN and ew.DATE_MAX is bc.DATE_MAX and ew.MAX_PERIOD_DAYS is bc.MAX_PERIOD_DAYS
    assert ew._parse_date is bc._parse_date
    assert (bc.DATE_MIN, bc.DATE_MAX, bc.MAX_PERIOD_DAYS) == (date(2020, 1, 1), date(2100, 12, 31), 400)


def test_w8_readme_section():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.89 \u2014 GET /telemetry/mystique/energy/window (0.122.0)" in readme
    section = readme[readme.index("## v1.89"):]
    for need in ("both inclusive", "`end` + 1", "no interpolation", "counter decreased", "`pending`",
                 "compare `snapshots.last_day` with `today`", "no EUR",
                 "a reset during a gap in the stored days is not detected"):
        assert need in section, need
