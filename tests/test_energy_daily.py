"""v1.104 - GET /telemetry/mystique/energy/daily.

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Each row is the /energy/window body for start = end = that local day, without snap_start/snap_end and without EUR.
"""
from __future__ import annotations

import ast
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

from app import energy_daily as ed
from app import energy_snapshots as es
from app import energy_today as et
from app import mqtt_cache as mc
from app.energy_snapshots import Snap
from app.main import app

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "dummy-v1104-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/daily"
WINDOW = "/telemetry/mystique/energy/window"
LISBON = ZoneInfo("Europe/Lisbon")
AS_OF = 1796126400.0  # 2026-12-01T12:00:00+00:00 (Lisbon = UTC in winter); today 2026-12-01
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
BODY_KEYS = ["schema_version", "source", "tz", "as_of", "as_of_t", "today", "days_requested",
             "snapshots", "days", "totals"]
SNAP_META_KEYS = ["count", "first_day", "last_day", "retention_days"]
TOTAL_KEYS = ["days_ok", "days_partial", "days_unknown", "days_pending"]
ROW_KEYS = ["day", "status", "reason", "late", "wh", "kwh"]
EUR_MARKERS = ("eur", "tariff", "price", "energy_eur", "power_eur", "total_eur", "amount")
BANNED_IMPORTS = (
    "bill_check", "energy_cost", "energy_window_cost", "energy_weeks_cost", "energy_months_cost",
)
BANNED_CALLS = ("_require_link", "_require_fresh", "backfill_from_snapshots")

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


def _get(client, days=None, headers=H):
    params = {} if days is None else {"days": days}
    return client.get(PATH, headers=headers, params=params)


def _ok(client, days=None):
    r = _get(client, days)
    assert r.status_code == 200, r.text
    return r.json()


def _row(body, day):
    rows = [r for r in body["days"] if r["day"] == day]
    assert len(rows) == 1, (day, [r["day"] for r in body["days"]])
    return rows[0]


def _walk_keys(obj):
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield k
            yield from _walk_keys(v)
    elif isinstance(obj, list):
        for item in obj:
            yield from _walk_keys(item)


def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def _called_names(src: str) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name):
                names.add(func.id)
            elif isinstance(func, ast.Attribute):
                names.add(func.attr)
    return names


def _dense(first: str, last: str, start_wh: int = 1_000_000, step: int = 1_000) -> dict[str, tuple[int, bool]]:
    d0, d1 = date.fromisoformat(first), date.fromisoformat(last)
    out = {}
    wh = start_wh
    while d0 <= d1:
        out[d0.isoformat()] = (wh, False)
        wh += step
        d0 += timedelta(days=1)
    return out


# --- M1..M6 auth, query, 503 order, future keys -------------------------------------------------------
def test_m1_auth_401_and_500_precede_422(client, monkeypatch):
    _install(NOV)
    assert _get(client, 0, headers={}).status_code == 401
    r = _get(client, "abc", headers={"Authorization": "Bearer wrong-dummy"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert client.get(PATH + "?days=0").status_code == 401
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    assert _get(client, 0).status_code == 500
    assert client.get(PATH, headers=H).status_code == 500


def test_m2_default_days_is_31(client):
    _install(NOV)
    b = _ok(client)
    assert b["days_requested"] == 31 and len(b["days"]) == 31
    spec = client.get("/openapi.json", headers=H).json()
    params = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"]}
    assert params["days"]["schema"]["default"] == 31
    assert params["days"]["schema"]["minimum"] == 1
    assert params["days"]["schema"]["maximum"] == 399


@pytest.mark.parametrize("value", [0, -1, "0", "-1"])
def test_m3_ge_1_rejects_zero_and_negative(client, value):
    _install(NOV)
    r = _get(client, value)
    assert r.status_code == 422, r.text


@pytest.mark.parametrize("value", [400, 401, "400"])
def test_m4_le_399_rejects_400(client, value):
    _install(NOV)
    r = _get(client, value)
    assert r.status_code == 422, r.text
    assert _ok(client, 399)["days_requested"] == 399
    assert _ok(client, 1)["days_requested"] == 1


@pytest.mark.parametrize("value", ["1.5", "true", "false", "", "abc"])
def test_m5_non_int_days_is_422(client, value):
    _install(NOV)
    r = _get(client, value)
    assert r.status_code == 422, r.text


def test_m6_timezone_unavailable_precedes_empty_and_hides_future_keys(client, monkeypatch):
    et.set_wall_time_for_tests(lambda: AS_OF)
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-12-05": (1, False)})  # only a future key
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-11-30": (5_170_000, False), "2026-12-01": (5_175_000, False), "2026-12-05": (9_999_999, False)})
    assert "2026-12-05" in es.get_snapshots()
    b = _ok(client, 2)
    assert b["snapshots"] == {"count": 2, "first_day": "2026-11-30", "last_day": "2026-12-01", "retention_days": 400}
    assert [row["day"] for row in b["days"]] == ["2026-11-30", "2026-12-01"]
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client, 0)
    assert r.status_code == 422  # 422 before 503
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}


# --- M7..M9 oldest first, inclusive today, dense length -----------------------------------------------
def test_m7_oldest_first(client):
    _install(NOV)
    days = [row["day"] for row in _ok(client, 5)["days"]]
    assert days == sorted(days)
    assert days[0] < days[-1]


def test_m8_window_is_today_minus_n_minus_1_through_today(client):
    _install(NOV)
    b = _ok(client, 4)
    assert [row["day"] for row in b["days"]] == ["2026-11-28", "2026-11-29", "2026-11-30", "2026-12-01"]
    assert b["days"][-1]["day"] == b["today"] == "2026-12-01"
    assert b["days"][-1]["status"] == "pending"


def test_m9_length_equals_days_requested_even_when_store_is_short(client):
    _install({"2026-11-30": (5_170_000, False), "2026-12-01": (5_175_000, False)})
    for n in (31, 399):
        b = _ok(client, n)
        assert b["days_requested"] == n and len(b["days"]) == n
        assert b["days"][0]["day"] == (date(2026, 12, 1) - timedelta(days=n - 1)).isoformat()
        assert b["days"][-1]["day"] == "2026-12-01"


# --- M10 yesterday with both snaps absent is unknown, not pending --------------------------------------
def test_m10_yesterday_missing_both_snaps_is_unknown_not_pending(client):
    # Teca N-2: D == yesterday, snap[yesterday] and snap[today] both absent.
    # Step 1 (start missing and D < today) must win over step 3 (end is today and absent -> pending).
    _install({"2026-11-28": (5_000_000, False)})
    row = _row(_ok(client, 3), "2026-11-30")
    assert row["status"] == "unknown" and row["reason"] == "missing snapshot"
    assert row["wh"] is None and row["kwh"] is None
    win = client.get(WINDOW, headers=H, params={"start": "2026-11-30", "end": "2026-11-30"}).json()
    assert win["status"] == "unknown" and win["reason"] == "missing snapshot"


# --- M11..M16 pending / decreased / partial / reason ---------------------------------------------------
def test_m11_today_is_pending_with_null_reason(client):
    _install(NOV)
    row = _row(_ok(client, 1), "2026-12-01")
    assert row["status"] == "pending" and row["reason"] is None
    assert row["wh"] is None and row["kwh"] is None


def test_m12_yesterday_waits_for_todays_snapshot(client):
    _install({k: v for k, v in NOV.items() if k != "2026-12-01"})
    row = _row(_ok(client, 2), "2026-11-30")
    assert row["status"] == "pending" and row["reason"] is None
    assert row["wh"] is None and row["kwh"] is None
    es.put_snap_for_tests("2026-12-01", 5_175_000, _midnight("2026-12-01"), False)
    row2 = _row(_ok(client, 2), "2026-11-30")
    assert row2["status"] == "ok" and row2["kwh"] == 5.0


def test_m13_counter_decreased_is_unknown(client):
    _install({"2026-11-30": (5_170_000, False), "2026-12-01": (40, False)})
    row = _row(_ok(client, 2), "2026-11-30")
    assert row["status"] == "unknown" and row["reason"] == "counter decreased"
    assert row["wh"] is None and row["kwh"] is None


def test_m14_late_start_is_partial(client):
    _install({"2026-11-29": (5_160_000, True), "2026-11-30": (5_170_000, False), "2026-12-01": (5_175_000, False)})
    row = _row(_ok(client, 3), "2026-11-29")
    assert row["status"] == "partial" and row["late"] is True and row["reason"] is None
    assert row["wh"] == 10_000 and row["kwh"] == 10.0


def test_m15_late_end_is_partial(client):
    _install({"2026-11-29": (5_160_000, False), "2026-11-30": (5_170_000, True), "2026-12-01": (5_175_000, False)})
    row = _row(_ok(client, 3), "2026-11-29")
    assert row["status"] == "partial" and row["late"] is True and row["kwh"] == 10.0


def test_m16_reason_null_unless_unknown(client):
    _install({
        "2026-11-28": (5_150_000, False),
        "2026-11-29": (5_160_000, True),
        "2026-11-30": (5_170_000, False),
        "2026-12-01": (5_175_000, False),
    })
    b = _ok(client, 5)
    by_status = {}
    for row in b["days"]:
        by_status.setdefault(row["status"], []).append(row)
        if row["status"] == "unknown":
            assert row["reason"] in ("missing snapshot", "counter decreased")
        else:
            assert row["reason"] is None, row
    assert "ok" in by_status and "partial" in by_status and "pending" in by_status and "unknown" in by_status


# --- M17..M20 nulls, half-up, late pairs, window parity ------------------------------------------------
def test_m17_pending_and_unknown_have_null_wh_kwh_and_zero_wh_is_ok(client):
    _install({"2026-11-29": (5_000, False), "2026-11-30": (5_000, False), "2026-12-01": (5_000, False)})
    b = _ok(client, 4)
    pending = _row(b, "2026-12-01")
    unknown = _row(b, "2026-11-28")
    zero = _row(b, "2026-11-29")
    assert pending["status"] == "pending" and pending["wh"] is None and pending["kwh"] is None
    assert unknown["status"] == "unknown" and unknown["wh"] is None and unknown["kwh"] is None
    assert zero["status"] == "ok" and zero["wh"] == 0 and zero["kwh"] == 0.0
    assert type(zero["wh"]) is int and type(zero["kwh"]) is float


def test_m18_kwh_tenths_half_up_kills_float_round(client):
    _install({
        "2026-11-28": (1_000_000, False),
        "2026-11-29": (1_000_050, False),  # +50 Wh -> 0.1
        "2026-11-30": (1_000_200, False),  # +150 Wh -> 0.2
        "2026-12-01": (1_000_200, False),
    })
    b = _ok(client, 4)
    fifty = _row(b, "2026-11-28")
    one_fifty = _row(b, "2026-11-29")
    assert fifty["wh"] == 50 and fifty["kwh"] == 0.1
    assert one_fifty["wh"] == 150 and one_fifty["kwh"] == 0.2
    assert round(0.15, 1) == 0.1  # the float rule this must not use
    assert et.kwh_tenths(50) == 0.1 and et.kwh_tenths(150) == 0.2


def test_m19_late_flag_single_sided_zero_snap_and_today(client):
    # Teca N-2: (True, False), (False, True), (None, None) -> late False, today late start -> pending+late.
    _install({
        "2026-11-27": (5_140_000, True),
        "2026-11-28": (5_150_000, False),
        "2026-11-29": (5_160_000, False),
        "2026-11-30": (5_170_000, True),
        "2026-12-01": (5_175_000, True),
    })
    b = _ok(client, 7)
    start_late = _row(b, "2026-11-27")
    end_late = _row(b, "2026-11-29")
    neither = _row(b, "2026-11-28")
    missing = _row(b, "2026-11-25")  # snap[D] and snap[D+1] both absent
    today = _row(b, "2026-12-01")
    assert start_late["status"] == "partial" and start_late["late"] is True
    assert end_late["status"] == "partial" and end_late["late"] is True
    assert neither["status"] == "ok" and neither["late"] is False
    assert missing["status"] == "unknown" and missing["late"] is False
    assert today["status"] == "pending" and today["late"] is True and today["reason"] is None


@pytest.mark.parametrize("as_of,days,tz_name", [
    (AS_OF, 7, "Europe/Lisbon"),
    (datetime(2026, 3, 30, 12, 0, tzinfo=LISBON).timestamp(), 4, "Europe/Lisbon"),  # includes 2026-03-29 23 h
    (datetime(2026, 10, 26, 12, 0, tzinfo=LISBON).timestamp(), 4, "Europe/Lisbon"),  # includes 2026-10-25 25 h
    (datetime(2024, 3, 1, 12, 0, tzinfo=LISBON).timestamp(), 4, "Europe/Lisbon"),  # leap day 2024-02-29
    (datetime(2026, 1, 2, 12, 0, tzinfo=LISBON).timestamp(), 4, "Europe/Lisbon"),  # year boundary
])
def test_m20_parity_with_one_day_window(client, monkeypatch, as_of, days, tz_name):
    monkeypatch.setenv("MAGNETO_TZ", tz_name)
    tz = ZoneInfo(tz_name)
    today = datetime.fromtimestamp(as_of, tz=tz).date()
    first = today - timedelta(days=days + 1)
    last = today
    snaps = _dense(first.isoformat(), last.isoformat(), start_wh=2_000_000, step=2_100)
    # Make the DST / leap / year-boundary neighbour a non-round delta so a 86400 s bug would show.
    _install(snaps, as_of=as_of, tz=tz)
    body = _ok(client, days)
    assert body["today"] == today.isoformat()
    for row in body["days"]:
        win = client.get(WINDOW, headers=H, params={"start": row["day"], "end": row["day"]})
        assert win.status_code == 200, win.text
        w = win.json()
        assert (row["status"], row["reason"], row["late"], row["wh"], row["kwh"]) == (
            w["status"], w["reason"], w["late"], w["wh"], w["kwh"]
        ), row["day"]
    if today == date(2026, 3, 30):
        dst = _row(body, "2026-03-29")
        assert dst["status"] == "ok" and dst["wh"] == 2_100
    if today == date(2026, 10, 26):
        dst = _row(body, "2026-10-25")
        assert dst["status"] == "ok" and dst["wh"] == 2_100
    if today == date(2024, 3, 1):
        assert _row(body, "2024-02-29")["day"] == "2024-02-29"
    if today == date(2026, 1, 2):
        assert [r["day"] for r in body["days"]] == ["2025-12-30", "2025-12-31", "2026-01-01", "2026-01-02"]


# --- M21..M24 totals, immutability, key order, no EUR, static bans -------------------------------------
def test_m21_totals_are_status_counts_summing_to_days_requested(client):
    _install({
        "2026-11-28": (5_150_000, False),
        "2026-11-29": (5_160_000, True),
        "2026-11-30": (5_170_000, False),
        "2026-12-01": (5_175_000, False),
    })
    b = _ok(client, 5)
    t = b["totals"]
    assert list(t) == TOTAL_KEYS
    assert t["days_ok"] + t["days_partial"] + t["days_unknown"] + t["days_pending"] == b["days_requested"] == 5
    counted = {k: 0 for k in TOTAL_KEYS}
    for row in b["days"]:
        counted["days_" + row["status"]] += 1
    assert t == counted
    assert t["days_pending"] == 1 and t["days_unknown"] >= 1 and t["days_partial"] >= 1 and t["days_ok"] >= 1


def test_m22_input_snaps_are_not_mutated(client):
    snaps = {
        "2026-11-30": Snap(wh=5_170_000, t=AS_OF, late=False),
        "2026-12-01": Snap(wh=5_175_000, t=AS_OF, late=False),
        "2026-12-05": Snap(wh=9, t=AS_OF, late=False),
    }
    before = {k: (s.wh, s.t, s.late) for k, s in snaps.items()}
    keys_before = list(snaps)
    body = ed.build_daily(snaps, now=AS_OF, tz=LISBON, days=3)
    assert body is not None
    assert list(snaps) == keys_before
    assert {k: (s.wh, s.t, s.late) for k, s in snaps.items()} == before
    _install(NOV)
    stored = es.get_snapshots()
    stored_before = {k: (s.wh, s.t, s.late) for k, s in stored.items()}
    assert _get(client, 7).status_code == 200
    after = es.get_snapshots()
    assert {k: (s.wh, s.t, s.late) for k, s in after.items()} == stored_before


def test_m23_exact_key_order_and_schema_version(client):
    _install(NOV)
    b = _ok(client, 3)
    assert list(b) == BODY_KEYS
    assert list(b["snapshots"]) == SNAP_META_KEYS
    assert list(b["totals"]) == TOTAL_KEYS
    assert b["schema_version"] == 1
    assert b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon"
    for row in b["days"]:
        assert list(row) == ROW_KEYS
        assert "snap_start" not in row and "snap_end" not in row


def test_m24_zero_eur_keys_and_static_source_bans(client):
    _install(NOV)
    b = _ok(client, 3)
    keys = [k.lower() for k in _walk_keys(b)]
    for marker in EUR_MARKERS:
        assert not any(marker in k for k in keys), marker
    module = (ROOT / "app/energy_daily.py").read_text(encoding="utf-8")
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_energy_daily("):
                 main.index('\n@app.get("/telemetry/mystique/energy/window/cost")')]
    imported = _imported(module) | _imported(route)
    for banned in BANNED_IMPORTS:
        assert not any(banned in name for name in imported), banned
        assert banned not in module and banned not in route
    called = _called_names(module) | _called_names(route)
    for banned in BANNED_CALLS:
        assert banned not in called
        assert banned not in module and banned not in route
    assert "Depends(require_bearer_token)" in route
    assert b"\r" not in (ROOT / "app/energy_daily.py").read_bytes()
    assert 'version="' + app.version + '"' in (ROOT / "app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]


def test_no_504_while_link_down(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install(NOV)
    mc._link_down_since = 1.0
    assert mc.get_last_energy_wh() is None
    r = _get(client, 3)
    assert r.status_code == 200, r.text


def test_one_read_of_the_store_and_the_clock(client, monkeypatch):
    _install(NOV)
    calls = {"snaps": 0, "clock": 0}
    real_snaps = es.get_snapshots

    def counted_snaps():
        calls["snaps"] += 1
        return real_snaps()

    et.set_wall_time_for_tests(lambda: (calls.__setitem__("clock", calls["clock"] + 1), AS_OF)[1])
    monkeypatch.setattr(es, "get_snapshots", counted_snaps)
    assert _get(client, 31).status_code == 200
    assert calls == {"snaps": 1, "clock": 1}


def test_readme_section_appended_after_v1101():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.101 — GET /telemetry/mystique/energy/window/cost (0.125.0)" in readme
    assert "## v1.104 — GET /telemetry/mystique/energy/daily (0.126.0)" in readme
    assert readme.index("## v1.101") < readme.index("## v1.104")
    section = readme[readme.index("## v1.104"):]
    for need in ("days=N", "1..399", "default `31`", "kWh only", "oldest first",
                 "64 -> 65", "`pyproject.toml` stays 0.11.0"):
        assert need in section, need
