"""v1.95 - GET /telemetry/mystique/energy/weeks (paper /workspace/v195-api-weeks/paper-r1/paper-v195-r1.md section 7).

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Every test here fails on main 3f35b57a (no route, no module, version 0.122.0).
A week is the ISO-8601 week in MAGNETO_TZ: its readings are the snapshots of its Monday and of the next Monday.
"""
from __future__ import annotations

import ast
import hashlib
import os
from datetime import date, datetime, timedelta, timezone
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
TOKEN = "dummy-v195-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/weeks"
LISBON = ZoneInfo("Europe/Lisbon")
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
REF = date(2024, 1, 1)
SHAS = {
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/energy_months_cost.py": "9e98a340d2e58a92452d2e27cf89ca56924618c39d4d5108070183ddd09a6761",
    "app/energy_window.py": "f19d78e973230b4ea15e7974a8124eda9becf3d23410561da64c3a3fc895288b",
    "app/energy_midnights.py": "14d707fb18a3381bf3e3cd11a6ba467a405da1d46320aee372108c130801b02c",
    "app/energy_today.py": "1deac6c68535a2ec3df88ca2bb8b6fce24b77bf884b472b5dbae18c3a0dda078",
    "app/energy_days.py": "d1f67413901ff570630cb5174715279b13e15325b8c41ba9209835667903810b",
    "app/energy_cost.py": "80cec9775874f7d26ef9bce49268a737d66be52f17f18d17a89e84f94c7b9841",
    "app/bill_check.py": "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a",
    "app/state_persist.py": "c711e01e5088a11778b5707693cee17c8bcd0c8a30addcc0a94db0459f55ab4e",
    "app/auth.py": "d89d4dd8d24ed09b5d58960826e8ec40cd05d977d357294f9be056fbcfa5c833",
}
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
BODY_KEYS = {"schema_version", "source", "tz", "as_of", "as_of_t", "today", "weeks_requested", "snapshots", "weeks",
             "totals"}
ROW_KEYS = {"week", "start_day", "end_day", "days_in_week", "days_covered", "status", "reason", "snap_start",
            "snap_end", "wh", "kwh"}
SNAP_KEYS = {"date", "wh", "t", "late"}
TOTAL_KEYS = {"weeks_ok", "weeks_partial", "weeks_unknown", "weeks_pending", "weeks_in_progress"}


def _at(y, m, d, hh=12, mm=0, ss=0, tz=LISBON) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=tz).timestamp()


AS_OF = _at(2026, 12, 9)  # Wednesday; current week 2026-W50 (Mon 2026-12-07)


def _wh(day: date) -> int:
    """Strictly increasing, uneven daily steps: a Sunday or Tuesday reading never equals a Monday delta."""
    n = (day - REF).days
    return 1_000_000 + 1200 * n + n * n


def _dense(first: str, last: str, late: frozenset = frozenset()) -> dict[str, tuple[int, bool]]:
    d0, d1 = date.fromisoformat(first), date.fromisoformat(last)
    out = {}
    while d0 <= d1:
        out[d0.isoformat()] = (_wh(d0), d0.isoformat() in late)
        d0 += timedelta(days=1)
    return out


def _d(s: str) -> date:
    return date.fromisoformat(s)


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


def _get(client, weeks=None, headers=H):
    params = {} if weeks is None else {"weeks": weeks}
    return client.get(PATH, headers=headers, params=params)


def _ok(client, weeks=None):
    r = _get(client, weeks)
    assert r.status_code == 200, r.text
    return r.json()


def _row(body, label):
    rows = [w for w in body["weeks"] if w["week"] == label]
    assert len(rows) == 1, (label, [w["week"] for w in body["weeks"]])
    return rows[0]


# --- K1 shape, default, range ----------------------------------------------------------------------------------
def test_k1_shape_and_default_eight_weeks(client):
    _install(_dense("2026-10-01", "2026-12-09"))
    b = _ok(client)
    assert set(b) == BODY_KEYS
    assert b["schema_version"] == 1 and b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-12-09" and b["as_of"] == "2026-12-09T12:00:00+00:00"
    assert b["as_of_t"] == AS_OF and b["weeks_requested"] == 8 and len(b["weeks"]) == 8
    assert b["snapshots"] == {"count": 70, "first_day": "2026-10-01", "last_day": "2026-12-09", "retention_days": 400}
    assert [w["week"] for w in b["weeks"]] == [f"2026-W{n}" for n in range(43, 51)]
    assert [w["start_day"] for w in b["weeks"]][-1] == "2026-12-07" and b["weeks"][-1]["end_day"] == "2026-12-13"
    for row in b["weeks"]:
        assert set(row) == ROW_KEYS and row["days_in_week"] == 7
        assert _d(row["start_day"]).weekday() == 0 and _d(row["end_day"]) - _d(row["start_day"]) == timedelta(days=6)
        assert set(row["snap_start"]) == SNAP_KEYS and set(row["snap_end"]) == SNAP_KEYS
    starts = [_d(w["start_day"]) for w in b["weeks"]]
    assert all(b2 - a == timedelta(days=7) for a, b2 in zip(starts, starts[1:]))
    assert set(b["totals"]) == TOTAL_KEYS
    assert b["totals"] == {"weeks_ok": 7, "weeks_partial": 0, "weeks_unknown": 0, "weeks_pending": 0,
                           "weeks_in_progress": 1}
    assert isinstance(b["weeks"][0]["wh"], int) and isinstance(b["weeks"][0]["kwh"], float)


@pytest.mark.parametrize("weeks", [1, 2, 57])
def test_k1_range_is_inclusive(client, weeks):
    _install(_dense("2026-10-01", "2026-12-09"))
    b = _ok(client, weeks)
    assert len(b["weeks"]) == weeks and b["weeks_requested"] == weeks
    assert b["weeks"][-1]["week"] == "2026-W50"


@pytest.mark.parametrize("bad", ["0", "58", "-1", "abc", "1.5", "", "1e1"])
def test_k1_bad_weeks_is_fastapi_422(client, bad):
    _install(_dense("2026-12-01", "2026-12-09"))
    r = client.get(PATH, headers=H, params={"weeks": bad})
    assert r.status_code == 422, (bad, r.text)
    assert isinstance(r.json()["detail"], list)


@pytest.mark.parametrize("weekday", range(7))
def test_k1_57_weeks_stay_inside_the_400_day_retention(client, weekday):
    today = date(2026, 12, 7) + timedelta(days=weekday)
    _install(_dense("2026-12-01", "2026-12-13"), as_of=_at(today.year, today.month, today.day))
    b = _ok(client, 57)
    oldest = _d(b["weeks"][0]["start_day"])
    assert 392 <= (today - oldest).days <= 398 < 400
    assert oldest.weekday() == 0


@pytest.mark.parametrize("weekday", range(7))
def test_k1_real_retention_trim_oldest_of_57_weeks_is_ok(client, weekday):
    """N-190: seed ~430 days with the clock at today so the 400-day trim runs.

    The cell above seeds under EARLY, so the trim never deletes. Here the wall
    clock is today while the days are stored, and the oldest of 57 weeks stays ok.
    """
    today = date(2026, 12, 7) + timedelta(days=weekday)  # Mon..Sun of 2026-W50
    et.set_wall_time_for_tests(lambda: _at(today.year, today.month, today.day))
    seeded_first = today - timedelta(days=430)  # 431 days inclusive, past the cutoff
    day = seeded_first
    while day <= today:
        es.put_snap_for_tests(day.isoformat(), _wh(day), _midnight(day.isoformat()), False)
        day += timedelta(days=1)
    stored = es.get_snapshots()
    cutoff = today - timedelta(days=400)
    assert seeded_first < cutoff and seeded_first.isoformat() not in stored
    assert min(stored) == cutoff.isoformat() and len(stored) == 401
    b = _ok(client, 57)
    oldest = b["weeks"][0]
    assert oldest["week"] == "2025-W46" and oldest["start_day"] == "2025-11-10"
    assert oldest["status"] == "ok" and oldest["reason"] is None and oldest["days_covered"] == 7
    assert oldest["wh"] == _wh(_d("2025-11-17")) - _wh(_d("2025-11-10"))
    assert 392 <= (today - _d(oldest["start_day"])).days <= 398


# --- K2 ISO labels, W53, year edge ----------------------------------------------------------------------------
def test_k2_week_53_exists_and_uses_the_iso_year(client):
    _install(_dense("2026-12-01", "2027-01-06"), as_of=_at(2027, 1, 6))
    b = _ok(client, 3)
    assert [w["week"] for w in b["weeks"]] == ["2026-W52", "2026-W53", "2027-W01"]
    w53 = _row(b, "2026-W53")
    assert (w53["start_day"], w53["end_day"]) == ("2026-12-28", "2027-01-03")
    assert w53["status"] == "ok" and w53["wh"] == _wh(_d("2027-01-04")) - _wh(_d("2026-12-28"))
    assert w53["snap_end"]["date"] == "2027-01-04"


def test_k2_w01_that_starts_in_december(client):
    _install(_dense("2024-12-01", "2025-01-08"), as_of=_at(2025, 1, 8))
    b = _ok(client, 3)
    assert [w["week"] for w in b["weeks"]] == ["2024-W52", "2025-W01", "2025-W02"]
    w01 = _row(b, "2025-W01")
    assert (w01["start_day"], w01["end_day"]) == ("2024-12-30", "2025-01-05")
    assert w01["status"] == "ok" and w01["wh"] == _wh(_d("2025-01-06")) - _wh(_d("2024-12-30"))


def test_k2_labels_match_the_iso_calendar_2020_to_2030():
    from app import energy_weeks as ew
    monday = date(2019, 12, 30)  # 2020-W01
    seen = []
    while monday <= date(2030, 12, 30):
        label = ew.week_label(monday)
        y, w = label.split("-W")
        assert len(y) == 4 and len(w) == 2
        assert date.fromisocalendar(int(y), int(w), 1) == monday, label
        seen.append(label)
        monday += timedelta(days=7)
    assert len(seen) == len(set(seen))
    assert sorted(s for s in seen if s.endswith("-W53")) == ["2020-W53", "2026-W53"]
    assert ew.week_label(date(2030, 12, 30)) == "2031-W01"


def test_k2_year_edge_rows_are_contiguous(client):
    _install(_dense("2026-11-01", "2027-01-20"), as_of=_at(2027, 1, 20))
    b = _ok(client, 6)
    assert [w["week"] for w in b["weeks"]] == ["2026-W51", "2026-W52", "2026-W53", "2027-W01", "2027-W02", "2027-W03"]
    for row in b["weeks"][:-1]:
        nxt = _d(row["start_day"]) + timedelta(days=7)
        assert row["wh"] == _wh(nxt) - _wh(_d(row["start_day"])), row["week"]


# --- K3 Monday-to-Monday readings, parity with /energy/window -----------------------------------------------
def test_k3_week_reads_monday_and_next_monday(client):
    _install(_dense("2026-10-01", "2026-12-09"))
    b = _ok(client)
    for row in b["weeks"][:-1]:
        mon = _d(row["start_day"])
        assert row["snap_start"]["date"] == mon.isoformat()
        assert row["snap_end"]["date"] == (mon + timedelta(days=7)).isoformat()
        assert row["wh"] == _wh(mon + timedelta(days=7)) - _wh(mon)
        assert row["status"] == "ok" and row["reason"] is None and row["days_covered"] == 7


def test_k3_kwh_is_tenths_half_up(client):
    _install({"2026-11-30": (1_000_000, False), "2026-12-07": (1_012_250, False)})
    row = _row(_ok(client, 2), "2026-W49")
    assert row["wh"] == 12_250 and row["kwh"] == 12.3  # half-even would give 12.2


def test_k3_interior_gaps_do_not_matter(client):
    _install({k: v for k, v in _dense("2026-11-23", "2026-12-07").items() if _d(k).weekday() == 0})
    b = _ok(client, 3)
    assert _row(b, "2026-W48")["status"] == "ok" and _row(b, "2026-W49")["status"] == "ok"


def test_k3_zero_kwh_week_is_ok_not_null(client):
    _install({"2026-11-30": (5_000, False), "2026-12-07": (5_000, False)})
    row = _row(_ok(client, 2), "2026-W49")
    assert (row["status"], row["wh"], row["kwh"]) == ("ok", 0, 0.0)


def test_k3_equals_energy_window_for_the_same_days(client):
    _install(_dense("2026-10-01", "2026-12-09", late=frozenset({"2026-11-16"})))
    b = _ok(client)
    for row in b["weeks"][:-1]:
        w = client.get("/telemetry/mystique/energy/window", headers=H,
                       params={"start": row["start_day"], "end": row["end_day"]}).json()
        assert w["days"] == row["days_covered"] == 7
        assert (w["status"], w["wh"], w["kwh"]) == (row["status"], row["wh"], row["kwh"]), row["week"]
        assert w["snap_start"] == row["snap_start"] and w["snap_end"] == row["snap_end"]


# --- K4 DST weeks, Lisbon Monday, midnight edge, TZ cells -----------------------------------------------------
@pytest.mark.parametrize("label,mon,as_of,off0,off1,hours", [
    ("2026-W13", "2026-03-23", (2026, 4, 8), "+00:00", "+01:00", 167),  # Sun 2026-03-29 spring forward
    ("2026-W43", "2026-10-19", (2026, 11, 4), "+01:00", "+00:00", 169),  # Sun 2026-10-25 fall back
])
def test_k4_dst_week_is_seven_days(client, label, mon, as_of, off0, off1, hours):
    m = _d(mon)
    _install(_dense((m - timedelta(days=7)).isoformat(), date(*as_of).isoformat()), as_of=_at(*as_of))
    row = _row(_ok(client, 4), label)
    assert row["start_day"] == mon and row["days_in_week"] == 7 and row["days_covered"] == 7
    assert row["snap_start"]["t"].endswith(off0) and row["snap_end"]["t"].endswith(off1)
    t0 = datetime.fromisoformat(row["snap_start"]["t"])
    t1 = datetime.fromisoformat(row["snap_end"]["t"])
    assert (t1 - t0) == timedelta(hours=hours)
    assert row["wh"] == _wh(m + timedelta(days=7)) - _wh(m) and row["status"] == "ok"


def test_k4_summer_as_of_uses_lisbon_offset(client):
    """N-189: as_of is MAGNETO_TZ. Mid-summer Lisbon (WEST) ends in +01:00."""
    _install(_dense("2026-07-01", "2026-07-15"), as_of=_at(2026, 7, 15))
    b = _ok(client, 1)
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-07-15"
    assert b["as_of"] == "2026-07-15T12:00:00+01:00"
    assert b["as_of"].endswith("+01:00")


def test_k4_week_turns_at_lisbon_monday_not_utc_monday(client):
    # 2026-03-29T23:30Z is Monday 2026-03-30 00:30 WEST: Lisbon is in W14, UTC is still in W13.
    as_of = datetime(2026, 3, 29, 23, 30, tzinfo=timezone.utc).timestamp()
    _install(_dense("2026-03-01", "2026-03-30"), as_of=as_of)
    b = _ok(client, 2)
    assert b["today"] == "2026-03-30"
    assert [w["week"] for w in b["weeks"]] == ["2026-W13", "2026-W14"]
    assert _row(b, "2026-W13")["status"] == "ok"
    cur = _row(b, "2026-W14")
    assert (cur["status"], cur["days_covered"], cur["wh"]) == ("in_progress", 0, 0)


def test_k4_one_second_either_side_of_monday_midnight(client):
    snaps = _dense("2026-11-01", "2026-11-30")
    _install(snaps, as_of=_at(2026, 11, 29, 23, 59, 59))
    b = _ok(client, 2)
    assert b["weeks"][-1]["week"] == "2026-W48" and b["weeks"][-1]["status"] == "in_progress"
    assert b["weeks"][-1]["snap_end"]["date"] == "2026-11-29"  # Nov 30 is the local future, hidden
    et.set_wall_time_for_tests(lambda: _at(2026, 11, 30, 0, 0, 0))
    b = _ok(client, 2)
    assert [w["week"] for w in b["weeks"]] == ["2026-W48", "2026-W49"]
    assert _row(b, "2026-W48")["status"] == "ok" and _row(b, "2026-W49")["status"] == "in_progress"


@pytest.mark.parametrize("name,today,label", [
    ("UTC", "2026-03-29", "2026-W13"),
    ("Europe/Lisbon", "2026-03-30", "2026-W14"),
    ("America/Los_Angeles", "2026-03-29", "2026-W13"),
])
def test_k4_tz_cells(client, monkeypatch, name, today, label):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    as_of = datetime(2026, 3, 29, 23, 30, tzinfo=timezone.utc).timestamp()
    _install(_dense("2026-03-01", "2026-03-31"), as_of=as_of, tz=tz)
    b = _ok(client, 1)
    assert b["tz"] == name and b["today"] == today and b["weeks"][0]["week"] == label


# --- K5 missing midnights, statuses, current partial week -----------------------------------------------------
def test_k5_empty_store_is_503(client):
    et.set_wall_time_for_tests(lambda: AS_OF)
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}


def test_k5_future_only_store_is_empty(client):
    _install({"2026-12-10": (1, False), "2027-01-04": (2, False)})
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    # N-188: a mixed store still hides future-dated keys. count, first_day and last_day
    # are the visible days only; the future keys stay stored.
    snaps = _dense("2026-12-07", "2026-12-09")
    snaps["2026-12-10"] = (9_000_000, False)
    snaps["2027-06-01"] = (9_100_000, False)
    _install(snaps)
    b = _ok(client, 2)
    assert b["snapshots"]["count"] == 3
    assert b["snapshots"]["first_day"] == "2026-12-07"
    assert b["snapshots"]["last_day"] == "2026-12-09"
    assert b["today"] == "2026-12-09"
    stored = es.get_snapshots()
    assert "2026-12-10" in stored and "2027-06-01" in stored


def test_k5_missing_monday_is_unknown_missing(client):
    snaps = _dense("2026-11-23", "2026-12-09")
    del snaps["2026-11-30"]
    _install(snaps)
    b = _ok(client, 3)
    w48, w49 = _row(b, "2026-W48"), _row(b, "2026-W49")
    assert (w48["status"], w48["reason"], w48["snap_end"]) == ("unknown", "missing snapshot", None)
    assert (w49["status"], w49["reason"], w49["snap_start"]) == ("unknown", "missing snapshot", None)
    assert w49["snap_end"]["date"] == "2026-12-07" and w48["wh"] is None and w49["kwh"] is None


def test_k5_next_monday_today_not_stored_is_pending(client):
    _install(_dense("2026-11-23", "2026-12-06"), as_of=_at(2026, 12, 7))
    b = _ok(client, 3)
    assert _row(b, "2026-W48")["status"] == "ok"
    w49, w50 = _row(b, "2026-W49"), _row(b, "2026-W50")
    assert (w49["status"], w49["reason"], w49["wh"]) == ("pending", None, None)
    assert (w50["status"], w50["reason"], w50["snap_start"]) == ("pending", None, None)
    es.put_snap_for_tests("2026-12-07", _wh(_d("2026-12-07")), _midnight("2026-12-07"), False)
    b = _ok(client, 3)  # the same query once Monday's snapshot lands
    assert _row(b, "2026-W49")["status"] == "ok"
    cur = _row(b, "2026-W50")
    assert (cur["status"], cur["days_covered"], cur["wh"], cur["kwh"]) == ("in_progress", 0, 0, 0.0)


def test_k5_current_week_closes_at_the_newest_stored_snapshot(client):
    _install(_dense("2026-11-30", "2026-12-08"))  # today Wed 2026-12-09 not stored yet
    cur = _row(_ok(client, 2), "2026-W50")
    assert cur["status"] == "in_progress" and cur["snap_end"]["date"] == "2026-12-08"
    assert cur["days_covered"] == 1 and cur["wh"] == _wh(_d("2026-12-08")) - _wh(_d("2026-12-07"))


def test_k5_late_boundary_is_partial_past_week_only(client):
    _install(_dense("2026-11-30", "2026-12-09", late=frozenset({"2026-12-07"})))
    b = _ok(client, 2)
    w49, w50 = _row(b, "2026-W49"), _row(b, "2026-W50")
    assert (w49["status"], w49["snap_end"]["late"]) == ("partial", True) and w49["kwh"] is not None
    assert (w50["status"], w50["snap_start"]["late"]) == ("in_progress", True)  # as /energy/months
    assert b["totals"]["weeks_partial"] == 1


def test_k5_weeks_before_history_are_unknown_missing(client):
    _install(_dense("2026-11-23", "2026-12-09"))
    b = _ok(client, 6)
    assert [w["status"] for w in b["weeks"]] == ["unknown"] * 3 + ["ok", "ok", "in_progress"]
    assert all(w["reason"] == "missing snapshot" for w in b["weeks"][:3])
    assert b["totals"] == {"weeks_ok": 2, "weeks_partial": 0, "weeks_unknown": 3, "weeks_pending": 0,
                           "weeks_in_progress": 1}


def test_k5_stale_store_never_invents_a_close(client):
    _install(_dense("2026-11-01", "2026-11-20"))
    b = _ok(client, 6)
    assert b["snapshots"]["last_day"] == "2026-11-20"
    assert _row(b, "2026-W46")["status"] == "ok"
    for label in ("2026-W47", "2026-W48", "2026-W49", "2026-W50"):
        row = _row(b, label)
        assert (row["status"], row["reason"], row["wh"]) == ("unknown", "missing snapshot", None), label


# --- K6 counter decreased --------------------------------------------------------------------------------------
def test_k6_boundary_decrease_is_unknown(client):
    _install({"2026-11-30": (9_000, False), "2026-12-07": (8_000, False)})
    row = _row(_ok(client, 2), "2026-W49")
    assert (row["status"], row["reason"], row["wh"]) == ("unknown", "counter decreased", None)
    assert row["snap_start"]["wh"] == 9_000 and row["snap_end"]["wh"] == 8_000


def test_k6_interior_reset_is_unknown_even_when_the_end_is_higher(client):
    _install({"2026-11-30": (9_000, False), "2026-12-03": (100, False), "2026-12-07": (12_000, False)})
    row = _row(_ok(client, 2), "2026-W49")
    assert (row["status"], row["reason"], row["kwh"]) == ("unknown", "counter decreased", None)


def test_k6_reset_inside_the_current_week(client):
    _install({"2026-12-07": (9_000, False), "2026-12-08": (100, False), "2026-12-09": (200, False)})
    row = _row(_ok(client, 1), "2026-W50")
    assert (row["status"], row["reason"]) == ("unknown", "counter decreased")


def test_k6_reset_outside_the_week_does_not_matter(client):
    _install({"2026-11-29": (50_000, False), "2026-11-30": (1_000, False), "2026-12-07": (3_000, False),
              "2026-12-08": (10, False)})
    row = _row(_ok(client, 2), "2026-W49")
    assert (row["status"], row["wh"]) == ("ok", 2_000)


def test_k6_divergence_from_months_is_pinned(client):
    # /energy/months compares its two boundaries only (energy_months.py:62-68); the week scans every stored snapshot.
    _install({"2026-11-01": (1_000, False), "2026-11-02": (2_000, False), "2026-11-04": (10, False),
              "2026-11-09": (5_000, False), "2026-12-01": (9_000, False)})
    month = client.get("/telemetry/mystique/energy/months", headers=H, params={"months": 2}).json()["months"][0]
    assert (month["month"], month["status"], month["wh"]) == ("2026-11", "ok", 8_000)
    row = _row(_ok(client, 6), "2026-W45")
    assert row["start_day"] == "2026-11-02" and (row["status"], row["reason"]) == ("unknown", "counter decreased")


# --- K7 auth, precedence, 404, no 504 ------------------------------------------------------------------------
def test_k7_auth_and_precedence(client, monkeypatch):
    _install(_dense("2026-12-01", "2026-12-09"))
    assert _get(client, headers={}).status_code == 401
    r = _get(client, headers={"Authorization": "Bearer wrong-dummy"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert _get(client, 0, headers={}).status_code == 401  # 401 before 422
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    assert _get(client).status_code == 500
    assert _get(client, 0).status_code == 500  # 500 before 422


def test_k7_zone_error_precedes_empty_and_follows_422(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    assert _get(client, 0).status_code == 422


def test_k7_neighbour_paths_are_404(client):
    _install(_dense("2026-12-01", "2026-12-09"))
    assert _get(client).status_code == 200  # the real path answers, so the 404s mean something
    for p in ("/telemetry/mystique/energy/week", PATH + "/kwh", "/telemetry/mystique/weeks"):
        assert client.get(p, headers=H).status_code == 404, p


def test_k7_no_504_while_link_down_or_without_live_energy(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install(_dense("2026-12-01", "2026-12-09"))
    mc._link_down_since = 1.0
    assert mc.get_last_energy_wh() is None
    assert _get(client).status_code == 200


def _route_src() -> str:
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    return main[main.index("async def mystique_iso_weeks"):main.index('\n@app.get("/telemetry/mystique/energy/window")')]


def test_k7_route_has_no_wait_to_time_out():
    route = _route_src()
    for bad in ("await", "sleep", "wait_for", "timeout", "_require_link", "httpx", "requests"):
        assert bad not in route, bad


def test_k7_one_read_of_the_store_and_the_clock(client, monkeypatch):
    _install(_dense("2026-12-01", "2026-12-09"))
    calls = {"snaps": 0, "clock": 0}
    real_snaps = es.get_snapshots

    def counted_snaps():
        calls["snaps"] += 1
        return real_snaps()

    et.set_wall_time_for_tests(lambda: (calls.__setitem__("clock", calls["clock"] + 1), AS_OF)[1])
    monkeypatch.setattr(es, "get_snapshots", counted_snaps)
    assert _get(client, 57).status_code == 200
    assert calls == {"snaps": 1, "clock": 1}


# --- K8 read-only ----------------------------------------------------------------------------------------------
def test_k8_read_only(client):
    _install(_dense("2026-11-01", "2026-12-09"))
    before = es.get_snapshots()
    es.consume_persist_request()
    for n in (1, 8, 57):
        assert _get(client, n).status_code == 200
    assert es.get_snapshots() == before
    assert es.consume_persist_request() is False
    for verb in (client.post, client.put, client.delete, client.patch):
        assert verb(PATH, headers=H).status_code == 405


# --- K9 pins ---------------------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_k9_version_paths_get_only_and_frozen_files(client):
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    assert [p for p in spec["paths"] if "{" in p] == ["/control/sabretooth/relays/{rid}"]
    params = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"]}
    assert set(params) == {"weeks", "authorization"} and params["weeks"].get("required", False) is False
    sch = params["weeks"]["schema"]
    assert (sch["type"], sch["minimum"], sch["maximum"], sch["default"]) == ("integer", 1, 57, 8)
    writes = sorted(r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    for rel, want in SHAS.items():
        assert hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == want, rel
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_k9_module_and_route_are_pure_reads():
    module = (ROOT / "app/energy_weeks.py").read_bytes()
    assert b"\r" not in module
    text = module.decode("utf-8")
    assert _imported(text) <= {"datetime", "app.energy_today"}
    route = _route_src()
    for blob in (text, route):
        for bad in (".publish(", "aiomqtt", "open(", "save_state", "subscribe", "time.time", "datetime.now",
                    "strftime", "%W", "%U"):
            assert bad not in blob, bad
    assert _imported(route) <= {"app.energy_today", "app.energy_snapshots", "app.energy_weeks"}
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    # route order: after bill-check and before window, so the window, months/cost, midnights and months slices stay put
    assert main.index('@app.get("/telemetry/mystique/energy/bill-check")') < main.index(f'@app.get("{PATH}")') \
        < main.index('@app.get("/telemetry/mystique/energy/window")')
    for other in ("mystique_window_kwh", "mystique_energy_months", "mystique_energy_midnights", "mystique_months_cost",
                  "mystique_energy_bill_check"):
        assert not "mystique_iso_weeks".startswith(other) and not other.startswith("mystique_iso_weeks")


def test_k9_readme_section():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.95 \u2014 GET /telemetry/mystique/energy/weeks (0.123.0)" in readme
    section = readme[readme.index("## v1.95"):]
    for need in ("ISO-8601", "Monday 00:00", "167 h or 169 h", "`2026-W53`", "`2025-W01` starts 2024-12-30",
                 "never the calendar year", "no interpolation", "`in_progress`", "`counter decreased`",
                 "a reset during a gap in the stored days is not detected", "default 8, range 1-57",
                 "the same lax integer parsing as `/energy/months`", "`8_0` is read as 80",
                 "an NBSP or a tab is accepted", "an invalid first copy is ignored",
                 "the name is case-sensitive",
                 "compare `snapshots.last_day` with `today`",
                 "An `in_progress` row's kWh covers `start_day`..`snapshots.last_day` only",
                 "clients must show `days_covered` or the `snap_end` date",
                 "a stale feed can show 0.0 kWh",
                 "no EUR"):
        assert need in section, need
