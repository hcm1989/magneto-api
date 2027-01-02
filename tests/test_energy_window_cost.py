"""v1.101 - GET /telemetry/mystique/energy/window/cost (paper r1 section 7, review N-1..N-3).

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Prices the /energy/window body with the bill-check rule. ok and partial windows are priced; pending and
unknown windows have null EUR, never 0.00.
"""
from __future__ import annotations

import ast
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
from app import energy_snapshots as es
from app import energy_today as et
from app import mqtt_cache as mc
from app.main import app

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "dummy-v1101-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/window/cost"
WINDOW = "/telemetry/mystique/energy/window"
WEEKS_COST = "/telemetry/mystique/energy/weeks/cost"
LISBON = ZoneInfo("Europe/Lisbon")
AS_OF = 1796126400.0  # 2026-12-01T12:00:00+00:00 (Lisbon = UTC in winter); today 2026-12-01
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
FIXTURES = ROOT / "tests" / "fixtures" / "bill_window"
SHAS = {
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_weeks.py": "1e0ed444b2b5e90d554b8a260d3840a19440b5aea884f1065ed04d4e0b33eae4",
    "app/energy_weeks_cost.py": "de4ffdf6ef7d73ecaf9851230a1e1ca3826c42fadb161d4ed54299047a9c8f33",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/energy_months_cost.py": "9e98a340d2e58a92452d2e27cf89ca56924618c39d4d5108070183ddd09a6761",
    "app/energy_window.py": "f19d78e973230b4ea15e7974a8124eda9becf3d23410561da64c3a3fc895288b",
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
BODY_ORDER = [
    "schema_version", "source", "tz", "as_of", "as_of_t", "today", "start", "end", "days", "status",
    "reason", "late", "priced", "wh", "kwh", "energy_eur", "power_eur", "total_eur", "prices",
    "snap_start", "snap_end", "snapshots",
]
PRICES_ORDER = ["energy_eur_per_kwh", "power_eur_per_day", "source", "vat_included", "rounding"]
EUR_KEYS = ("energy_eur", "power_eur", "total_eur")
ROUNDING = "half-up to 0.01: energy = kwh x price, power = days x price, total = energy + power"
SNAP_KEYS = {"date", "wh", "t", "late"}
# Nov 2026 (30 days): 175.0 kWh from 2026-11-01 to 2026-12-01.
NOV = {
    "2026-11-01": (5_000_000, False),
    "2026-11-10": (5_050_000, False),
    "2026-11-11": (5_056_000, False),
    "2026-11-30": (5_170_000, False),
    "2026-12-01": (5_175_000, False),
}
SIBLINGS = (
    "mystique_energy_bill_check",
    "mystique_weeks_cost",
    "mystique_iso_weeks",
    "mystique_window_kwh",
    "mystique_months_cost",
    "mystique_energy_midnights",
    "mystique_energy_months",
)
SLICE_BANS = (
    "await", "sleep", "wait_for", "timeout", "_require_link", "httpx", "requests",
    "load_bills_file", "bills_path", ".publish(", "open(", "save_state", "subscribe",
    "time.time", "datetime.now",
)


def _at(y, m, d, hh=12, mm=0, ss=0, tz=LISBON) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=tz).timestamp()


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
    es.reset_for_tests()
    et.set_wall_time_for_tests(None)
    yield
    mc.reset_for_tests()
    es.reset_for_tests()
    et.set_wall_time_for_tests(None)


def _midnight(day: str, plus_s: float = 4.0, tz: ZoneInfo = LISBON) -> float:
    d = date.fromisoformat(day)
    return datetime(d.year, d.month, d.day, tzinfo=tz).timestamp() + plus_s


def _install(snaps: dict[str, tuple[int, bool]], as_of: float = AS_OF, tz: ZoneInfo = LISBON) -> None:
    et.set_wall_time_for_tests(lambda: EARLY)
    for day, (wh, late) in snaps.items():
        es.put_snap_for_tests(day, wh, _midnight(day, tz=tz), late)
    et.set_wall_time_for_tests(lambda: float(as_of))


def _install_fixture(name: str, as_of: float = AS_OF) -> None:
    et.set_wall_time_for_tests(lambda: EARLY)
    for line in (FIXTURES / name).read_text(encoding="utf-8").splitlines():
        day, wh, stamp, late_s = line.split()
        late = late_s.split("=", 1)[1] == "true"
        es.put_snap_for_tests(day, int(wh), datetime.fromisoformat(stamp).timestamp(), late)
    et.set_wall_time_for_tests(lambda: float(as_of))


def _get(client, start=None, end=None, headers=H, path=PATH):
    params = {}
    if start is not None:
        params["start"] = start
    if end is not None:
        params["end"] = end
    return client.get(path, headers=headers, params=params)


def _ok(client, start, end, path=PATH):
    r = _get(client, start, end, path=path)
    assert r.status_code == 200, r.text
    return r.json()


def _eur_null(body):
    assert body["priced"] is False
    assert all(body[k] is None for k in EUR_KEYS), body
    assert body["energy_eur"] != 0.0 and body["power_eur"] != 0.0 and body["total_eur"] != 0.0


# --- W1 shape and query validation -----------------------------------------------------------------------------
def test_w1_shape_ordered_keys_and_prices(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert list(b) == BODY_ORDER
    assert b["schema_version"] == 1
    assert b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-12-01"
    assert b["as_of"] == "2026-12-01T12:00:00+00:00" and b["as_of_t"] == AS_OF
    assert list(b["prices"]) == PRICES_ORDER
    assert b["prices"] == {
        "energy_eur_per_kwh": 0.1638, "power_eur_per_day": 0.2833, "source": "bill_check",
        "vat_included": False, "rounding": ROUNDING,
    }
    assert set(b["snap_start"]) == SNAP_KEYS and set(b["snap_end"]) == SNAP_KEYS
    assert b["snapshots"] == {"count": 5, "first_day": "2026-11-01", "last_day": "2026-12-01", "retention_days": 400}
    assert b["priced"] is True and isinstance(b["priced"], bool)
    window = _ok(client, "2026-11-01", "2026-11-30", path=WINDOW)
    for key in ("tz", "as_of", "as_of_t", "today", "start", "end", "days", "status", "reason",
                "late", "wh", "kwh", "snap_start", "snap_end", "snapshots"):
        assert b[key] == window[key], key


@pytest.mark.parametrize("start,end,detail", [
    ("2026-02-30", "2026-03-01", "bad date"),
    ("2026-11-01", "2026-13-01", "bad date"),
    ("2019-12-31", "2020-01-05", "date out of bounds"),
    ("2100-12-01", "2101-01-01", "date out of bounds"),
    ("2101-01-05", "2100-12-31", "date out of bounds"),
    ("2020-01-05", "2019-12-31", "date out of bounds"),
    ("2026-11-02", "2026-11-01", "end before start"),
    ("2025-10-26", "2026-11-30", "period too long"),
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
    {"start": "\u0662\u0660\u0662\u0666-11-01", "end": "2026-11-30"},
])
def test_w1_missing_or_malformed_is_fastapi_422(client, params):
    _install(NOV)
    r = client.get(PATH, headers=H, params=params)
    assert r.status_code == 422, r.text
    assert isinstance(r.json()["detail"], list)


def test_w1_bounds_are_inclusive_400_days_and_one_day(client):
    _install({
        "2025-10-27": (1_000_000, False),
        "2026-12-01": (1_400_000, False),
        "2026-11-10": (1_200_000, False),
        "2026-11-11": (1_206_000, False),
        "2020-01-01": (100, False),
        "2020-01-02": (200, False),
        "2100-12-31": (9_000_000, False),
        "2101-01-01": (9_001_000, False),
    })
    assert _ok(client, "2025-10-27", "2026-11-30")["days"] == 400
    assert _ok(client, "2026-11-10", "2026-11-10")["days"] == 1
    assert _get(client, "2020-01-01", "2020-01-01").status_code == 200
    # DATE_MAX itself is accepted by parse_window; the window is pending because end + 1 is after today.
    far = _ok(client, "2100-12-31", "2100-12-31")
    assert far["days"] == 1 and far["status"] == "pending"
    _eur_null(far)


# --- W2 pricing and rounding -----------------------------------------------------------------------------------
def test_w2_175_kwh_over_30_days(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "ok" and b["days"] == 30 and b["kwh"] == 175.0
    assert (b["energy_eur"], b["power_eur"], b["total_eur"]) == (28.67, 8.50, 37.17)
    assert round(175.0 * 0.1638, 2) == 28.66
    assert _d(b["total_eur"]) == bc.eur_for(_d(b["kwh"]), 30)


def test_w2_total_is_sum_of_rounded_terms(client):
    # 0.2 kWh over 7 days: energy 0.03276 -> 0.03, power 1.9831 -> 1.98; sum of rounded terms 2.01.
    # Rounding the raw sum 2.01586 gives 2.02.
    _install({"2026-11-23": (5_000_000, False), "2026-11-30": (5_000_200, False)})
    b = _ok(client, "2026-11-23", "2026-11-29")
    energy, power = Decimal("0.2") * Decimal("0.1638"), Decimal(7) * Decimal("0.2833")
    assert (energy, power) == (Decimal("0.03276"), Decimal("1.9831"))
    assert b["status"] == "ok" and b["kwh"] == 0.2 and b["days"] == 7
    assert (b["energy_eur"], b["power_eur"], b["total_eur"]) == (0.03, 1.98, 2.01)
    assert _d(b["total_eur"]) == _d(b["energy_eur"]) + _d(b["power_eur"])
    assert b["total_eur"] != float((energy + power).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def test_w2_zero_kwh_one_day_is_priced_power_only(client):
    _install({"2026-11-01": (5_000, False), "2026-11-02": (5_000, False)})
    b = _ok(client, "2026-11-01", "2026-11-01")
    assert b["status"] == "ok" and b["priced"] is True and b["wh"] == 0 and b["kwh"] == 0.0 and b["days"] == 1
    assert (b["energy_eur"], b["power_eur"], b["total_eur"]) == (0.0, 0.28, 0.28)
    assert b["energy_eur"] is not None


def test_w2_half_cent_tie_days_50_is_half_up(client):
    # N-2: 50 * 0.2833 = 14.165 -> 14.17 under ROUND_HALF_UP, 14.16 under ROUND_HALF_EVEN.
    start, end = date(2026, 10, 1), date(2026, 11, 19)
    assert (end - start).days + 1 == 50
    nxt = (end + timedelta(days=1)).isoformat()
    _install({start.isoformat(): (1_000_000, False), nxt: (1_000_000, False)})
    b = _ok(client, start.isoformat(), end.isoformat())
    raw = Decimal(50) * Decimal("0.2833")
    assert raw == Decimal("14.165")
    assert raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) == Decimal("14.17")
    assert raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN) == Decimal("14.16")
    assert b["status"] == "ok" and b["days"] == 50 and b["kwh"] == 0.0
    assert b["power_eur"] == 14.17 and b["power_eur"] != 14.16
    assert (b["energy_eur"], b["total_eur"]) == (0.0, 14.17)


def test_w2_prices_served_kwh_not_raw_wh(client):
    _install({"2026-11-01": (5_000_000, False), "2026-11-02": (5_000_000 + 12_349, False)})
    b = _ok(client, "2026-11-01", "2026-11-01")
    assert b["wh"] == 12_349 and b["kwh"] == 12.3 and b["energy_eur"] == 2.01  # raw 12.349 would be 2.02
    assert _d(b["energy_eur"]) != (Decimal(12_349) / Decimal(1000) * Decimal("0.1638")).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP)


def test_w2_equals_eur_for_and_bill_check_our_eur(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert _d(b["total_eur"]) == bc.eur_for(_d(b["kwh"]), b["days"])
    row = bc.evaluate_bill({"start": "2026-11-01", "end": "2026-11-30", "billed_kwh": 170, "amount_due_eur": 40},
                           date(2026, 12, 1))
    assert row["status"] == b["status"] == "ok"
    assert row["days"] == b["days"] and row["our_kwh"] == b["kwh"] and row["our_eur"] == b["total_eur"]
    assert row["snap_start"] == b["snap_start"] and row["snap_end_plus_1"] == b["snap_end"]


def test_w2_single_day_window_is_end_inclusive(client):
    _install(NOV)
    b = _ok(client, "2026-11-10", "2026-11-10")
    assert b["status"] == "ok" and b["days"] == 1 and b["wh"] == 6_000 and b["kwh"] == 6.0
    assert (b["snap_start"]["date"], b["snap_end"]["date"]) == ("2026-11-10", "2026-11-11")
    assert (b["energy_eur"], b["power_eur"], b["total_eur"]) == (0.98, 0.28, 1.26)


# --- W3 statuses -----------------------------------------------------------------------------------------------
def test_w3_ok_priced(client):
    _install(NOV)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "ok" and b["reason"] is None and b["late"] is False and b["priced"] is True
    assert b["energy_eur"] is not None and b["power_eur"] is not None and b["total_eur"] is not None


def test_w3_partial_priced_keeps_status(client):
    _install({"2026-11-01": (5_000_000, True), "2026-11-02": (5_005_000, False)})
    b = _ok(client, "2026-11-01", "2026-11-01")
    assert b["status"] == "partial" and b["late"] is True and b["priced"] is True
    assert b["kwh"] == 5.0
    assert (b["energy_eur"], b["power_eur"], b["total_eur"]) == (0.82, 0.28, 1.10)
    assert _d(b["total_eur"]) == bc.eur_for(_d(b["kwh"]), 1)


def test_w3_pending_unpriced_never_zero(client):
    _install(NOV)
    for start, end in (("2026-11-01", "2026-12-01"), ("2026-11-01", "2026-12-31"), ("2026-12-01", "2026-12-01")):
        b = _ok(client, start, end)
        assert b["status"] == "pending" and b["reason"] is None, (start, end)
        assert b["wh"] is None and b["kwh"] is None
        _eur_null(b)


def test_w3_unknown_missing_and_decreased_unpriced(client):
    _install(NOV)
    missing = _ok(client, "2026-10-15", "2026-11-30")
    assert missing["status"] == "unknown" and missing["reason"] == "missing snapshot"
    assert missing["wh"] is None and missing["kwh"] is None
    _eur_null(missing)
    es.reset_for_tests()
    _install({"2026-11-01": (5_000_000, False), "2026-11-02": (40, False)})
    decreased = _ok(client, "2026-11-01", "2026-11-01")
    assert decreased["status"] == "unknown" and decreased["reason"] == "counter decreased"
    assert decreased["wh"] is None and decreased["kwh"] is None
    _eur_null(decreased)


def test_w3_end_yesterday_waits_for_todays_snapshot(client):
    _install({k: v for k, v in NOV.items() if k != "2026-12-01"})
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["status"] == "pending" and b["kwh"] is None
    _eur_null(b)
    es.put_snap_for_tests("2026-12-01", 5_175_000, _midnight("2026-12-01"), False)
    b2 = _ok(client, "2026-11-01", "2026-11-30")
    assert b2["status"] == "ok" and b2["priced"] is True and b2["kwh"] == 175.0
    assert b2["total_eur"] == 37.17


# --- W4 fixtures, DST, time zones ------------------------------------------------------------------------------
def test_w4_dst_window_fixture_is_calendar_days(client):
    _install_fixture("dst_window.txt")
    b = _ok(client, "2026-10-11", "2026-11-10")
    assert b["status"] == "ok" and b["days"] == 31
    start = datetime(2026, 10, 11, tzinfo=LISBON)
    end = datetime(2026, 11, 11, tzinfo=LISBON)
    assert (end.timestamp() - start.timestamp()) / 3600 == 745  # 31 calendar days spanning the 25 h day
    assert b["priced"] is True
    assert _d(b["total_eur"]) == bc.eur_for(_d(b["kwh"]), 31)
    assert b["snap_start"]["date"] == "2026-10-11" and b["snap_end"]["date"] == "2026-11-11"


def test_w4_late_boundary_fixture_is_partial_and_priced(client):
    _install_fixture("late_boundary.txt")
    b = _ok(client, "2026-11-10", "2026-11-10")
    assert b["status"] == "partial" and b["late"] is True and b["priced"] is True
    assert b["snap_end"]["late"] is True and b["kwh"] is not None
    assert b["energy_eur"] is not None and b["power_eur"] == 0.28


def test_w4_decrease_fixture_is_unknown_unpriced(client):
    _install_fixture("decrease.txt")
    b = _ok(client, "2026-10-11", "2026-11-10")
    assert b["status"] == "unknown" and b["reason"] == "counter decreased"
    _eur_null(b)


def test_w4_coarse_boundary_fixture_still_prices(client):
    _install_fixture("coarse_boundary.txt")
    b = _ok(client, "2026-10-11", "2026-11-10")
    assert b["status"] in ("ok", "partial") and b["priced"] is True
    assert b["days"] == 31 and b["kwh"] is not None
    assert _d(b["total_eur"]) == bc.eur_for(_d(b["kwh"]), 31)


@pytest.mark.parametrize("name,day,nxt,off0,off1", [
    ("Europe/Lisbon", "2026-03-29", "2026-03-30", "+00:00", "+01:00"),  # 23 h spring-forward
    ("Europe/Lisbon", "2026-10-25", "2026-10-26", "+01:00", "+00:00"),  # 25 h fall-back
])
def test_w4_dst_single_day_is_one_calendar_day(client, monkeypatch, name, day, nxt, off0, off1):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    as_of = _at(2026, 4, 2) if day.startswith("2026-03") else AS_OF
    _install({day: (2_000_000, False), nxt: (2_009_100, False)}, as_of=as_of, tz=tz)
    b = _ok(client, day, day)
    assert b["status"] == "ok" and b["days"] == 1 and b["wh"] == 9_100 and b["kwh"] == 9.1
    assert b["priced"] is True and b["power_eur"] == 0.28
    assert b["snap_start"]["t"].endswith(off0) and b["snap_end"]["t"].endswith(off1)
    assert b["tz"] == name
    hours = (datetime.fromisoformat(b["snap_end"]["t"]).timestamp()
             - datetime.fromisoformat(b["snap_start"]["t"]).timestamp()) / 3600
    assert hours in (23.0, 25.0)


TZ_AS_OF = 1796094000.0  # 2026-12-01T03:00:00+00:00: Lisbon/UTC Dec 1 03:00, Los Angeles Nov 30 19:00


@pytest.mark.parametrize("name,today,status", [
    ("UTC", "2026-12-01", "ok"),
    ("Europe/Lisbon", "2026-12-01", "ok"),
    ("America/Los_Angeles", "2026-11-30", "pending"),
])
def test_w4_tz_cells(client, monkeypatch, name, today, status):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    _install({"2026-11-01": (5_000_000, False), "2026-11-30": (5_120_000, False), "2026-12-01": (5_175_000, False)},
             as_of=TZ_AS_OF, tz=tz)
    b = _ok(client, "2026-11-01", "2026-11-30")
    assert b["today"] == today and b["status"] == status and b["tz"] == name
    if status == "ok":
        assert b["priced"] is True and b["kwh"] == 175.0
        assert (b["energy_eur"], b["power_eur"], b["total_eur"]) == (28.67, 8.50, 37.17)
    else:
        _eur_null(b)


# --- W5 parity with /energy/window -----------------------------------------------------------------------------
def test_w5_matches_energy_window_and_keeps_snaps(client):
    _install(NOV)
    cost = _ok(client, "2026-11-01", "2026-11-30")
    window = _ok(client, "2026-11-01", "2026-11-30", path=WINDOW)
    for key in ("schema_version", "source", "tz", "as_of", "as_of_t", "today", "start", "end", "days",
                "status", "reason", "late", "wh", "kwh", "snap_start", "snap_end", "snapshots"):
        assert cost[key] == window[key], key
    assert "priced" not in window and "energy_eur" not in window
    assert cost["snap_start"] is not None and cost["snap_end"] is not None


def test_w5_window_and_weeks_cost_routes_unchanged(client):
    _install(NOV)
    window = client.get(WINDOW, headers=H, params={"start": "2026-11-01", "end": "2026-11-30"})
    assert window.status_code == 200
    body = window.json()
    assert "prices" not in body and "priced" not in body
    weeks = client.get(WEEKS_COST, headers=H)
    assert weeks.status_code == 200
    assert "weeks" in weeks.json()


# --- W6 auth, precedence, 404, no 504 --------------------------------------------------------------------------
def test_w6_auth_and_precedence(client, monkeypatch):
    _install(NOV)
    assert _get(client, "2026-11-01", "2026-11-30", headers={}).status_code == 401
    r = _get(client, "2026-11-01", "2026-11-30", headers={"Authorization": "Bearer wrong-dummy"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    assert client.get(PATH).status_code == 401  # 401 before the missing-parameter 422
    assert _get(client, "2026-11-02", "2026-11-01", headers={}).status_code == 401
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    assert _get(client, "2026-11-01", "2026-11-30").status_code == 500
    assert client.get(PATH, headers=H).status_code == 500  # 500 before 422


def test_w6_zone_error_precedes_empty_and_follows_422(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    assert _get(client, "2026-11-02", "2026-11-01").status_code == 422  # 422 before 503
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    empty = _get(client, "2026-11-01", "2026-11-30")
    assert empty.status_code == 503 and empty.json() == {"detail": "no energy snapshots yet"}


def test_w6_empty_and_future_only_503(client):
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-12-05": (1, False)})
    r2 = _get(client, "2026-11-01", "2026-11-30")
    assert r2.status_code == 503 and r2.json() == {"detail": "no energy snapshots yet"}


def test_w6_timezone_unavailable_before_empty_store(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Not/AZone")
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}


def test_w6_neighbour_paths_are_404(client):
    _install(NOV)
    assert _get(client, "2026-11-01", "2026-11-30").status_code == 200
    for p in (PATH + "s", PATH + "/eur", "/telemetry/mystique/energy/window/eur"):
        assert client.get(p, headers=H, params={"start": "2026-11-01", "end": "2026-11-30"}).status_code == 404, p


def test_w6_no_504_while_link_down_or_without_live_energy(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install(NOV)
    mc._link_down_since = 1.0
    assert mc.get_last_energy_wh() is None
    r = _get(client, "2026-11-01", "2026-11-30")
    assert r.status_code == 200, r.text


def test_w6_route_has_no_wait_to_time_out():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_window_cost"):
                 main.index('\n@app.get("/telemetry/mystique/energy/weeks/cost")')]
    for bad in SLICE_BANS:
        assert bad not in route, bad


def test_w6_one_read_of_the_store_and_the_clock(client, monkeypatch):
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


# --- W7 read-only ----------------------------------------------------------------------------------------------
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


# --- W8 pins, N-1..N-3 -----------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_w8_app_version_is_0_125_0(client):
    # N-3: app.version independently of pyproject.toml.
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version


def test_w8_pyproject_stays_0_11_0():
    # N-3: pyproject.toml independently of app.version.
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.11.0"' in text
    assert "0.125.0" not in text


def test_w8_openapi_paths_get_only_and_frozen_files(client):
    spec = client.get("/openapi.json", headers=H).json()
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    assert [p for p in spec["paths"] if "{" in p] == ["/control/sabretooth/relays/{rid}"]
    params = {p["name"]: p.get("required", False) for p in spec["paths"][PATH]["get"]["parameters"]}
    assert params == {"start": True, "end": True, "authorization": False}
    for p in spec["paths"][PATH]["get"]["parameters"]:
        if p["name"] in ("start", "end"):
            assert p["schema"]["pattern"] == "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
    writes = sorted(r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    for rel, want in SHAS.items():
        assert hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == want, rel


def test_w8_module_imports_are_decimal_and_bill_check_only():
    # N-3: pure-module import ceiling.
    module = (ROOT / "app/energy_window_cost.py").read_bytes()
    assert b"\r" not in module
    text = module.decode("utf-8")
    assert _imported(text) <= {"decimal", "app.bill_check"}
    from app import energy_window_cost as ewc
    assert ewc.EDP_ENERGY_EUR_PER_KWH is bc.EDP_ENERGY_EUR_PER_KWH
    assert ewc.EDP_POWER_EUR_PER_DAY is bc.EDP_POWER_EUR_PER_DAY
    assert bc.EDP_ENERGY_EUR_PER_KWH == Decimal("0.1638") and bc.EDP_POWER_EUR_PER_DAY == Decimal("0.2833")


def test_w8_route_order_non_prefix_and_source_slice():
    # N-1: bill-check < window/cost < weeks/cost; non-prefix vs 7 siblings; slice bans.
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert main.index('@app.get("/telemetry/mystique/energy/bill-check")') < main.index(
        '@app.get("/telemetry/mystique/energy/window/cost")') < main.index(
        '@app.get("/telemetry/mystique/energy/weeks/cost")')
    name = "mystique_window_cost"
    for other in SIBLINGS:
        assert not name.startswith(other) and not other.startswith(name), other
    route = main[main.index("async def mystique_window_cost"):
                 main.index('\n@app.get("/telemetry/mystique/energy/weeks/cost")')]
    for bad in SLICE_BANS:
        assert bad not in route, bad
    module = (ROOT / "app/energy_window_cost.py").read_text(encoding="utf-8")
    for blob in (module, route):
        for bad in (".publish(", "aiomqtt", "open(", "save_state", "subscribe", "time.time", "datetime.now",
                    "load_bills_file", "bills_path"):
            assert bad not in blob, bad
    assert _imported(route) <= {
        "app.energy_today", "app.energy_snapshots", "app.energy_window", "app.energy_window_cost",
    }
    assert "Depends(require_bearer_token)" in route
    assert 'pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"' in (
        (ROOT / "app/main.py").read_text(encoding="utf-8")
        [main.index('@app.get("/telemetry/mystique/energy/window/cost")'):
         main.index("async def mystique_window_cost")]
        + route
    )


def test_w8_readme_section():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.101 \u2014 GET /telemetry/mystique/energy/window/cost (0.125.0)" in readme
    section = readme[readme.index("## v1.101"):]
    for need in (
        "both inclusive",
        "`priced`",
        "null, never 0.00",
        "28.67 + 8.50 = 37.17",
        "0.03 + 1.98 = 2.01",
        "0.00 + 0.28 = 0.28",
        "14.17",
        "14.16",
        "`partial`",
        "snap_start",
        "snap_end",
        "`pyproject.toml` stays 0.11.0",
        "63 -> 64",
        ".github/workflows/ci.yml:31-49",
        "Mystique (ESP-01 + Countis E03)",
        "Sabretooth relays",
        "Mosquitto",
        "Home Assistant",
        "Apocalypse",
        "untouched/unpowered",
        "POST /control/sabretooth/relays/{rid}",
        "stays unused",
        "no MQTT",
        "2026-03-29",
        "2026-10-25",
    ):
        assert need in section, need
    assert "## v1.98 \u2014 GET /telemetry/mystique/energy/weeks/cost (0.124.0)" in readme
