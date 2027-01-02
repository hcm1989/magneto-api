"""v1.107 - GET /telemetry/mystique/energy/daily/cost.

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Prices the /energy/daily rows with the bill-check rule. ok and partial days are priced; pending and
unknown days have null EUR, never 0.00. Per-row ``priced`` is omitted (Q4).

Teca N-3: totals.kwh is emitted with _emit_kwh and is int | float | null (an exact integer when
whole, a float otherwise). Per-day row["kwh"] from build_daily is float | null.
"""
from __future__ import annotations

import ast
import copy
import hashlib
import os
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal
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
from app import energy_daily as ed
from app import energy_daily_cost as edc
from app import energy_snapshots as es
from app import energy_today as et
from app import mqtt_cache as mc
from app.energy_snapshots import Snap
from app.main import app

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "dummy-v1107-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/daily/cost"
DAILY = "/telemetry/mystique/energy/daily"
WINDOW_COST = "/telemetry/mystique/energy/window/cost"
LISBON = ZoneInfo("Europe/Lisbon")
AS_OF = 1796126400.0  # 2026-12-01T12:00:00+00:00 (Lisbon = UTC in winter); today 2026-12-01
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
SHAS = {
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_weeks.py": "1e0ed444b2b5e90d554b8a260d3840a19440b5aea884f1065ed04d4e0b33eae4",
    "app/energy_weeks_cost.py": "de4ffdf6ef7d73ecaf9851230a1e1ca3826c42fadb161d4ed54299047a9c8f33",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/energy_months_cost.py": "9e98a340d2e58a92452d2e27cf89ca56924618c39d4d5108070183ddd09a6761",
    "app/energy_window.py": "f19d78e973230b4ea15e7974a8124eda9becf3d23410561da64c3a3fc895288b",
    "app/energy_window_cost.py": "6ba02582e491b912bb66f5aaf8dd809c52cec8328d9a84fc12e80acd612c0d1f",
    "app/energy_daily.py": "2740d6a048010eebe3ec181a6c2cdf67e88214b0ae79bbe889b84ee6208e4fa4",
    "app/energy_midnights.py": "14d707fb18a3381bf3e3cd11a6ba467a405da1d46320aee372108c130801b02c",
    "app/energy_today.py": "1deac6c68535a2ec3df88ca2bb8b6fce24b77bf884b472b5dbae18c3a0dda078",
    "app/energy_days.py": "d1f67413901ff570630cb5174715279b13e15325b8c41ba9209835667903810b",
    "app/energy_hours.py": "11ef02b7b5c558d9f0ec90fa290e5b871e604f34f3d8dd81e0761e710d7e10dd",
    "app/energy_cost.py": "80cec9775874f7d26ef9bce49268a737d66be52f17f18d17a89e84f94c7b9841",
    "app/energy_snapshot.py": "d0c93f9008356b0801d3aa80fb53a157d0b95e8b298c15b031594ac761aedd05",
    "app/bill_check.py": "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a",
    "app/state_persist.py": "c711e01e5088a11778b5707693cee17c8bcd0c8a30addcc0a94db0459f55ab4e",
    "app/auth.py": "d89d4dd8d24ed09b5d58960826e8ec40cd05d977d357294f9be056fbcfa5c833",
    "app/mqtt_subscribe_only.py": "6212bb247e490f28c0fa33d74a4826e572654c29abece9a85f1be171fe007cdd",
    "app/relay_command.py": "c60724f823dd7a9adc7490b5c3d07982eb8815504bc647497213bd23a9f139fc",
    "app/loadshed.py": "9069a0a4a36e79c95976e4805052b7c63bb70b1db58795a0a6ebb3368fb376a7",
    "app/loadshed_summary.py": "8b59f7ac17e0b7dd636bc89dc59d7b73d53d37d2b0b0b5e7a2bf58e20d0f48ca",
    "app/loadshed_config.py": "10e6cc56dd5af49ddc497518cc81a6d1714cb1a2d4302a4f5cf2d51dfedf4462",
    "requirements.txt": "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de",
    "requirements-dev.txt": "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97",
    "pyproject.toml": "48acd09eab6cac7ef7d2a6710f8beb7c39c914a9532e41421245172ad2912531",
    ".github/workflows/ci.yml": "66c2f743fa31ce04a48069e8fe2c356826dfeeaf880eccff2c9f112a04061378",
    "deploy/magneto-api.service": "9b4232619154bc8b05ba0be62408ecd7de1baed3f5899f61d9b7146c7522689b",
}
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
BODY_KEYS = ["schema_version", "source", "tz", "as_of", "as_of_t", "today", "days_requested",
             "prices", "snapshots", "days", "totals"]
SNAP_META_KEYS = ["count", "first_day", "last_day", "retention_days"]
PRICES_ORDER = ["energy_eur_per_kwh", "power_eur_per_day", "source", "vat_included", "rounding"]
ROW_KEYS = ["day", "status", "reason", "late", "wh", "kwh", "energy_eur", "power_eur", "total_eur"]
# months/cost and weeks/cost order (energy_weeks_cost.py:77-89), not /energy/daily totals order.
TOTAL_KEYS = ["days_ok", "days_partial", "days_pending", "days_unknown", "days_priced",
              "days_unpriced", "kwh", "energy_eur", "power_eur", "total_eur"]
EUR_KEYS = ("energy_eur", "power_eur", "total_eur")
ROUNDING = "per day, half-up to 0.01: energy = kwh x price, power = 1 x price, total = energy + power"
BANNED_CALLS = ("_require_link", "_require_fresh", "backfill_from_snapshots")
SLICE_BANS = (
    "await", "sleep", "wait_for", "timeout", "_require_link", "_require_fresh",
    "backfill_from_snapshots", "httpx", "requests", "load_bills_file", "bills_path",
    ".publish(", "open(", "save_state", "subscribe", "time.time", "datetime.now",
)

NOV = {
    "2026-11-01": (5_000_000, False),
    "2026-11-10": (5_050_000, False),
    "2026-11-11": (5_056_000, False),
    "2026-11-30": (5_170_000, False),
    "2026-12-01": (5_175_000, False),
}


def _d(x):
    return Decimal(str(x))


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


def _eur_null(row):
    assert all(row[k] is None for k in EUR_KEYS), row
    assert row["energy_eur"] != 0.0 and row["power_eur"] != 0.0 and row["total_eur"] != 0.0
    assert row["power_eur"] != 0.28


def _dense(first: str, last: str, start_wh: int = 1_000_000, step: int = 1_000) -> dict[str, tuple[int, bool]]:
    d0, d1 = date.fromisoformat(first), date.fromisoformat(last)
    out = {}
    wh = start_wh
    while d0 <= d1:
        out[d0.isoformat()] = (wh, False)
        wh += step
        d0 += timedelta(days=1)
    return out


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


def _route_slice():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    return main[main.index("async def mystique_energy_daily_cost"):
                main.index('\n@app.get("/telemetry/mystique/energy/daily")')]


# --- auth, query, 503 order, no 504 -------------------------------------------------------------------
def test_auth_401_and_500_precede_422(client, monkeypatch):
    _install(NOV)
    assert _get(client, 0, headers={}).status_code == 401
    r = _get(client, "abc", headers={"Authorization": "Bearer wrong-dummy"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert client.get(PATH + "?days=0").status_code == 401
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    assert _get(client, 0).status_code == 500
    assert client.get(PATH, headers=H).status_code == 500


def test_default_days_is_31(client):
    _install(NOV)
    b = _ok(client)
    assert b["days_requested"] == 31 and len(b["days"]) == 31
    spec = client.get("/openapi.json", headers=H).json()
    params = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"]}
    assert params["days"]["schema"]["default"] == 31
    assert params["days"]["schema"]["minimum"] == 1
    assert params["days"]["schema"]["maximum"] == 399


@pytest.mark.parametrize("value", [0, -1, "0", "-1"])
def test_ge_1_rejects_zero_and_negative(client, value):
    _install(NOV)
    r = _get(client, value)
    assert r.status_code == 422, r.text


@pytest.mark.parametrize("value", [400, 401, "400"])
def test_le_399_rejects_400(client, value):
    _install(NOV)
    r = _get(client, value)
    assert r.status_code == 422, r.text
    assert _ok(client, 399)["days_requested"] == 399
    one = _ok(client, 1)
    assert one["days_requested"] == 1
    assert one["totals"]["days_priced"] == 0
    assert one["totals"]["kwh"] is None
    assert one["totals"]["energy_eur"] is None
    assert one["totals"]["power_eur"] is None
    assert one["totals"]["total_eur"] is None
    assert one["days"][0]["status"] == "pending"
    _eur_null(one["days"][0])


@pytest.mark.parametrize("value", ["1.5", "true", "false", "", "abc"])
def test_non_int_days_is_422(client, value):
    _install(NOV)
    r = _get(client, value)
    assert r.status_code == 422, r.text


def test_timezone_unavailable_precedes_empty_and_follows_422(client, monkeypatch):
    et.set_wall_time_for_tests(lambda: AS_OF)
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-12-05": (1, False)})
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install(NOV)
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client, 0)
    assert r.status_code == 422
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}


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


def test_input_bodies_and_snaps_are_not_mutated(client):
    snaps = {
        "2026-11-30": Snap(wh=5_170_000, t=AS_OF, late=False),
        "2026-12-01": Snap(wh=5_175_000, t=AS_OF, late=False),
        "2026-12-05": Snap(wh=9, t=AS_OF, late=False),
    }
    before = {k: (s.wh, s.t, s.late) for k, s in snaps.items()}
    keys_before = list(snaps)
    daily = ed.build_daily(snaps, now=AS_OF, tz=LISBON, days=3)
    assert daily is not None
    daily_before = copy.deepcopy(daily)
    cost = edc.build_daily_cost(daily)
    assert daily == daily_before
    assert list(snaps) == keys_before
    assert {k: (s.wh, s.t, s.late) for k, s in snaps.items()} == before
    cost["days"][0]["status"] = "mutated"
    cost["snapshots"]["count"] = -1
    cost["totals"]["days_ok"] = -1
    assert daily == daily_before
    _install(NOV)
    stored = es.get_snapshots()
    stored_before = {k: (s.wh, s.t, s.late) for k, s in stored.items()}
    daily_http = client.get(DAILY, headers=H, params={"days": 7}).json()
    daily_http_before = copy.deepcopy(daily_http)
    assert _get(client, 7).status_code == 200
    after = es.get_snapshots()
    assert {k: (s.wh, s.t, s.late) for k, s in after.items()} == stored_before
    assert client.get(DAILY, headers=H, params={"days": 7}).json() == daily_http_before


def test_static_bans_no_backfill_link_or_fresh():
    module = (ROOT / "app/energy_daily_cost.py").read_text(encoding="utf-8")
    route = _route_slice()
    called = _called_names(module) | _called_names(route)
    for banned in BANNED_CALLS:
        assert banned not in called
        assert banned not in module and banned not in route
    for bad in SLICE_BANS:
        assert bad not in route, bad
    assert "Depends(require_bearer_token)" in route
    assert _imported(module) <= {"decimal", "app.bill_check"}
    assert b"\r" not in (ROOT / "app/energy_daily_cost.py").read_bytes()


# --- pricing, rounding, statuses ----------------------------------------------------------------------
def test_ok_and_partial_are_priced_pending_and_unknown_are_null(client):
    _install({
        "2026-11-28": (5_150_000, False),
        "2026-11-29": (5_160_000, True),
        "2026-11-30": (5_170_000, False),
        "2026-12-01": (5_175_000, False),
    })
    b = _ok(client, 5)
    ok = _row(b, "2026-11-30")
    partial = _row(b, "2026-11-29")
    pending = _row(b, "2026-12-01")
    unknown = _row(b, "2026-11-27")
    assert ok["status"] == "ok" and ok["kwh"] == 5.0
    assert (ok["energy_eur"], ok["power_eur"], ok["total_eur"]) == (0.82, 0.28, 1.10)
    assert partial["status"] == "partial" and partial["late"] is True
    assert partial["kwh"] == 10.0
    assert (partial["energy_eur"], partial["power_eur"], partial["total_eur"]) == (1.64, 0.28, 1.92)
    assert pending["status"] == "pending" and pending["wh"] is None
    _eur_null(pending)
    assert unknown["status"] == "unknown" and unknown["reason"] == "missing snapshot"
    _eur_null(unknown)
    es.reset_for_tests()
    _install({"2026-11-30": (5_170_000, False), "2026-12-01": (40, False)})
    decreased = _row(_ok(client, 2), "2026-11-30")
    assert decreased["status"] == "unknown" and decreased["reason"] == "counter decreased"
    _eur_null(decreased)


def test_measured_zero_wh_is_priced_power_only(client):
    _install({"2026-11-29": (5_000, False), "2026-11-30": (5_000, False), "2026-12-01": (5_000, False)})
    zero = _row(_ok(client, 3), "2026-11-29")
    assert zero["status"] == "ok" and zero["wh"] == 0 and zero["kwh"] == 0.0
    assert (zero["energy_eur"], zero["power_eur"], zero["total_eur"]) == (0.0, 0.28, 0.28)
    assert type(zero["kwh"]) is float


def test_half_up_tie_kwh_75_is_not_half_even(client):
    # Teca N-3 / M8: 75.0 * 0.1638 = 12.285 -> 12.29 under ROUND_HALF_UP, 12.28 under ROUND_HALF_EVEN.
    raw = Decimal("75.0") * Decimal("0.1638")
    assert raw == Decimal("12.285")
    assert raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) == Decimal("12.29")
    assert raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN) == Decimal("12.28")
    _install({"2026-11-30": (1_000_000, False), "2026-12-01": (1_075_000, False)})
    row = _row(_ok(client, 2), "2026-11-30")
    assert row["status"] == "ok" and row["kwh"] == 75.0
    assert row["energy_eur"] == 12.29 and row["energy_eur"] != 12.28
    assert (row["power_eur"], row["total_eur"]) == (0.28, 12.57)
    assert _d(row["total_eur"]) == bc.eur_for(_d(row["kwh"]), 1)


def test_prices_served_kwh_not_raw_wh(client):
    _install({"2026-11-30": (5_000_000, False), "2026-12-01": (5_000_000 + 12_349, False)})
    row = _row(_ok(client, 2), "2026-11-30")
    assert row["wh"] == 12_349 and row["kwh"] == 12.3 and row["energy_eur"] == 2.01
    assert _d(row["energy_eur"]) != (Decimal(12_349) / Decimal(1000) * Decimal("0.1638")).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP)


@pytest.mark.parametrize("as_of,days,tz_name", [
    (AS_OF, 7, "Europe/Lisbon"),
    (datetime(2026, 3, 30, 12, 0, tzinfo=LISBON).timestamp(), 4, "Europe/Lisbon"),
    (datetime(2026, 10, 26, 12, 0, tzinfo=LISBON).timestamp(), 4, "Europe/Lisbon"),
])
def test_row_parity_with_eur_for_and_one_day_window_cost(client, monkeypatch, as_of, days, tz_name):
    monkeypatch.setenv("MAGNETO_TZ", tz_name)
    tz = ZoneInfo(tz_name)
    today = datetime.fromtimestamp(as_of, tz=tz).date()
    first = today - timedelta(days=days + 1)
    snaps = _dense(first.isoformat(), today.isoformat(), start_wh=2_000_000, step=2_100)
    _install(snaps, as_of=as_of, tz=tz)
    body = _ok(client, days)
    assert body["today"] == today.isoformat()
    for row in body["days"]:
        win = client.get(WINDOW_COST, headers=H, params={"start": row["day"], "end": row["day"]})
        assert win.status_code == 200, win.text
        w = win.json()
        assert (row["status"], row["reason"], row["late"], row["wh"], row["kwh"]) == (
            w["status"], w["reason"], w["late"], w["wh"], w["kwh"]
        ), row["day"]
        if row["wh"] is None:
            _eur_null(row)
            assert w["priced"] is False
            assert (w["energy_eur"], w["power_eur"], w["total_eur"]) == (None, None, None)
        else:
            assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (
                w["energy_eur"], w["power_eur"], w["total_eur"]
            ), row["day"]
            assert _d(row["total_eur"]) == bc.eur_for(_d(row["kwh"]), 1)
            assert row["power_eur"] == 0.28
    if today == date(2026, 3, 30):
        dst = _row(body, "2026-03-29")
        assert dst["status"] == "ok" and dst["wh"] == 2_100 and dst["power_eur"] == 0.28
    if today == date(2026, 10, 26):
        dst = _row(body, "2026-10-25")
        assert dst["status"] == "ok" and dst["wh"] == 2_100 and dst["power_eur"] == 0.28


def test_totals_kwh_emit_int_or_float_or_null_while_row_kwh_is_float(client):
    # Teca N-3: _emit_kwh returns int | float | null for totals.kwh; row["kwh"] is float | null.
    _install({"2026-11-30": (1_000_000, False), "2026-12-01": (1_005_000, False)})
    whole = _ok(client, 2)
    priced = _row(whole, "2026-11-30")
    pending = _row(whole, "2026-12-01")
    assert priced["kwh"] == 5.0 and type(priced["kwh"]) is float
    assert pending["kwh"] is None
    assert whole["totals"]["kwh"] == 5 and type(whole["totals"]["kwh"]) is int
    es.reset_for_tests()
    _install({"2026-11-30": (1_000_000, False), "2026-12-01": (1_005_100, False)})
    frac = _ok(client, 2)
    assert _row(frac, "2026-11-30")["kwh"] == 5.1 and type(_row(frac, "2026-11-30")["kwh"]) is float
    assert frac["totals"]["kwh"] == 5.1 and type(frac["totals"]["kwh"]) is float
    es.reset_for_tests()
    _install(NOV)
    none = _ok(client, 1)
    assert none["totals"]["days_priced"] == 0
    assert none["totals"]["kwh"] is None
    assert none["days"][0]["kwh"] is None


def test_totals_are_sums_of_already_rounded_priced_rows(client):
    snaps = _dense("2026-11-01", "2026-12-01", start_wh=1_000_000, step=1_000)
    _install(snaps)
    b = _ok(client, 31)
    priced_rows = [r for r in b["days"] if r["wh"] is not None]
    assert len(priced_rows) == 30
    assert b["totals"]["days_priced"] == 30
    assert b["totals"]["days_unpriced"] == 1
    assert b["totals"]["power_eur"] == 8.4
    assert b["totals"]["power_eur"] == sum(r["power_eur"] for r in priced_rows)
    assert b["totals"]["power_eur"] != 8.50
    assert b["totals"]["energy_eur"] == float(sum((_d(r["energy_eur"]) for r in priced_rows), Decimal(0)))
    assert b["totals"]["total_eur"] == float(
        _d(b["totals"]["energy_eur"]) + _d(b["totals"]["power_eur"])
    )
    kwh_sum = sum((_d(r["kwh"]) for r in priced_rows), Decimal(0))
    assert b["totals"]["kwh"] == bc._emit_kwh(kwh_sum)
    # Re-pricing the summed kWh is a different energy total: 30 x 1.0 kWh -> 30 x 0.16 = 4.80,
    # while round_half_up(30.0 x 0.1638) = 4.91.
    raw_energy = (kwh_sum * Decimal("0.1638")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    assert kwh_sum == Decimal("30.0")
    assert b["totals"]["energy_eur"] == 4.80
    assert raw_energy == Decimal("4.91")
    assert _d(b["totals"]["energy_eur"]) != raw_energy
    t = b["totals"]
    assert t["days_ok"] + t["days_partial"] + t["days_pending"] + t["days_unknown"] == 31
    assert t["days_priced"] + t["days_unpriced"] == 31


def test_exact_key_order_prices_and_schema(client):
    _install(NOV)
    b = _ok(client, 3)
    assert list(b) == BODY_KEYS
    assert list(b["prices"]) == PRICES_ORDER
    assert b["prices"] == {
        "energy_eur_per_kwh": 0.1638,
        "power_eur_per_day": 0.2833,
        "source": "bill_check",
        "vat_included": False,
        "rounding": ROUNDING,
    }
    assert list(b["snapshots"]) == SNAP_META_KEYS
    assert list(b["totals"]) == TOTAL_KEYS
    assert b["schema_version"] == 1
    assert b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    daily = client.get(DAILY, headers=H, params={"days": 3}).json()
    for key in ("source", "tz", "as_of", "as_of_t", "today", "days_requested", "snapshots"):
        assert b[key] == daily[key], key
    for row, src in zip(b["days"], daily["days"]):
        assert list(row) == ROW_KEYS
        assert "priced" not in row
        for key in ("day", "status", "reason", "late", "wh", "kwh"):
            assert row[key] == src[key], key


def test_daily_route_still_has_zero_eur_keys(client):
    _install(NOV)
    daily = client.get(DAILY, headers=H, params={"days": 3}).json()
    blob = str(daily).lower()
    for marker in ("energy_eur", "power_eur", "total_eur", "prices"):
        assert marker not in blob


# --- pins ---------------------------------------------------------------------------------------------
def test_openapi_version_paths_get_only_and_frozen_files(client):
    assert 'version="' + app.version + '"' in (ROOT / "app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    params = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"]}
    assert params["days"]["schema"]["default"] == 31
    assert [p for p in spec["paths"] if "{" in p] == ["/control/sabretooth/relays/{rid}"]
    writes = sorted(r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    for rel, want in SHAS.items():
        assert hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == want, rel
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert bc.EDP_ENERGY_EUR_PER_KWH == Decimal("0.1638")
    assert bc.EDP_POWER_EUR_PER_DAY == Decimal("0.2833")
    assert edc.EDP_ENERGY_EUR_PER_KWH is bc.EDP_ENERGY_EUR_PER_KWH
    assert edc.EDP_POWER_EUR_PER_DAY is bc.EDP_POWER_EUR_PER_DAY


def test_route_order_and_source_slice():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert main.index('@app.get("/telemetry/mystique/energy/bill-check")') < main.index(
        '@app.get("/telemetry/mystique/energy/daily/cost")') < main.index(
        '@app.get("/telemetry/mystique/energy/daily")')
    route = _route_slice()
    assert "Depends(require_bearer_token)" in route
    assert "days: int = Query(default=31, ge=1, le=399)" in (
        main[main.index('@app.get("/telemetry/mystique/energy/daily/cost")'):
             main.index("async def mystique_energy_daily_cost")]
        + route
    )
    imported = _imported(route)
    assert imported <= {
        "app.energy_today", "app.energy_snapshots", "app.energy_daily", "app.energy_daily_cost",
    }
    assert "snaps = get_snapshots()" in route
    assert "now = wall_time()" in route
    for banned in BANNED_CALLS:
        assert banned not in route


def test_readme_section_appended_after_v1104():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.101 — GET /telemetry/mystique/energy/window/cost (0.125.0)" in readme
    assert "## v1.104 — GET /telemetry/mystique/energy/daily (0.126.0)" in readme
    assert "## v1.107 — GET /telemetry/mystique/energy/daily/cost (0.127.0)" in readme
    assert readme.index("## v1.101") < readme.index("## v1.104") < readme.index("## v1.107")
    section = readme[readme.index("## v1.107"):]
    for need in (
        "days=N",
        "1..399",
        "default `31`",
        "0.1638",
        "0.2833",
        "null, never 0.00",
        "0.00 + 0.28 = 0.28",
        "12.29",
        "12.28",
        "75.0",
        "8.4",
        "8.50",
        "int | float | null",
        "float | null",
        "_emit_kwh",
        "`pyproject.toml` stays 0.11.0",
        "65 -> 66",
        "2026-03-29",
        "2026-10-25",
        "energy_weeks_cost.py:77-89",
    ):
        assert need in section, need
