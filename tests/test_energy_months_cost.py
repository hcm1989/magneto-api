"""v1.86 - GET /telemetry/mystique/energy/months/cost (paper /workspace/v186-api-months-cost/paper.md section 7).

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
Every test here fails on main bff59196 (no route, no module, version 0.120.0).
"""
from __future__ import annotations

import ast
import hashlib
import os
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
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
TOKEN = "dummy-v186-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/months/cost"
MONTHS = "/telemetry/mystique/energy/months"
COST = "/telemetry/mystique/energy/cost"
LISBON = ZoneInfo("Europe/Lisbon")
AS_OF = 1796126400.0  # 2026-12-01T12:00:00+00:00 (Lisbon = UTC in winter)
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
SHAS = {
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/bill_check.py": "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a",
    "app/energy_cost.py": "80cec9775874f7d26ef9bce49268a737d66be52f17f18d17a89e84f94c7b9841",
    "app/energy_midnights.py": "14d707fb18a3381bf3e3cd11a6ba467a405da1d46320aee372108c130801b02c",
}
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
BODY_KEYS = {"schema_version", "source", "tz", "as_of", "as_of_t", "today", "months_requested", "prices",
             "snapshots", "months", "totals"}
ROW_KEYS = {"month", "start_day", "end_day", "days_in_month", "days_covered", "status", "reason", "wh", "kwh",
            "energy_eur", "power_eur", "total_eur"}
TOTALS_KEYS = {"months_ok", "months_partial", "months_in_progress", "months_pending", "months_unknown",
               "months_priced", "months_unpriced", "kwh", "energy_eur", "power_eur", "total_eur"}
EUR_KEYS = ("energy_eur", "power_eur", "total_eur")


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


def _get(client, months=None, path=PATH):
    return client.get(path, headers=H) if months is None else client.get(path, headers=H, params={"months": months})


def _row(body, month):
    return next(r for r in body["months"] if r["month"] == month)


def _d(x):
    return Decimal(str(x))


# A mixed store at AS_OF (today 2026-12-01): Sep partial (late end snap), Oct partial (late start snap), Nov ok (175 kWh tie),
# Dec in_progress over 0 days (only today's snapshot).
MIXED = {
    "2026-09-01": (5_000_000, False),
    "2026-10-01": (5_100_000, True),
    "2026-11-01": (5_300_000, False),
    "2026-12-01": (5_475_000, False),
}


# --- C1 shape, default, range --------------------------------------------------------------------------------
def test_c1_shape_and_prices(client):
    _install(MIXED)
    r = _get(client, 4)
    assert r.status_code == 200, r.text
    b = r.json()
    assert set(b) == BODY_KEYS
    assert b["schema_version"] == 1
    assert b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-12-01"
    assert b["as_of"] == "2026-12-01T12:00:00+00:00" and b["as_of_t"] == AS_OF
    assert b["months_requested"] == 4
    assert b["prices"] == {"energy_eur_per_kwh": 0.1638, "power_eur_per_day": 0.2833, "source": "bill_check",
                           "vat_included": False,
                           "rounding": "per month, half-up to 0.01: energy = kwh x price, power = days_covered x price, "
                                       "total = energy + power"}
    assert b["snapshots"] == {"count": 4, "first_day": "2026-09-01", "last_day": "2026-12-01", "retention_days": 400}
    assert [r["month"] for r in b["months"]] == ["2026-09", "2026-10", "2026-11", "2026-12"]
    assert all(set(r) == ROW_KEYS for r in b["months"])
    assert set(b["totals"]) == TOTALS_KEYS


def test_c1_default_12_and_range(client):
    _install(MIXED)
    b = _get(client).json()
    assert b["months_requested"] == 12 and len(b["months"]) == 12
    assert b["months"][-1]["month"] == "2026-12" and b["months"][0]["month"] == "2026-01"
    assert len(_get(client, 13).json()["months"]) == 13
    assert len(_get(client, 1).json()["months"]) == 1
    for bad in (0, 14, -1, "x", ""):
        assert _get(client, bad).status_code == 422, bad


# --- C2 ONE rounding rule: the bill-check rule ----------------------------------------------------------------
def test_c2_ok_month_uses_half_up_per_term(client):
    _install(MIXED)
    nov = _row(_get(client, 4).json(), "2026-11")
    assert nov["status"] == "ok" and nov["wh"] == 175_000 and nov["kwh"] == 175.0 and nov["days_covered"] == 30
    # 175 kWh x 0.1638 = 28.6650: half-up 28.67 (half-even and float round() give 28.66). 30 x 0.2833 = 8.499 -> 8.50.
    assert nov["energy_eur"] == 28.67 and nov["power_eur"] == 8.5 and nov["total_eur"] == 37.17
    assert round(175.0 * 0.1638, 2) == 28.66  # the float rule this route must NOT use


def test_c2_total_is_sum_of_rounded_terms_not_rounded_sum(client):
    # 0.4 kWh over a 30-day month: energy 0.06552 -> 0.07, power 8.499 -> 8.50; sum of rounded terms 8.57.
    # Rounding the raw sum 0.06552 + 8.499 = 8.56452 would give 8.56, so this splits the two rules.
    _install({"2026-11-01": (5_000_000, False), "2026-12-01": (5_000_000 + 400, False)})
    nov = _row(_get(client, 2).json(), "2026-11")
    e, p = Decimal("0.4") * Decimal("0.1638"), Decimal(30) * Decimal("0.2833")
    assert (e, p) == (Decimal("0.06552"), Decimal("8.499"))
    assert (nov["energy_eur"], nov["power_eur"], nov["total_eur"]) == (0.07, 8.5, 8.57)
    assert nov["total_eur"] != float((e + p).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))  # 8.56: the rounded-sum rule
    assert _d(nov["total_eur"]) == _d(nov["energy_eur"]) + _d(nov["power_eur"])


def test_c2_row_equals_bill_check_eur_for_and_our_eur(client):
    _install(MIXED)
    b = _get(client, 4).json()
    for month, start, end, days in (("2026-11", "2026-11-01", "2026-11-30", 30), ("2026-09", "2026-09-01", "2026-09-30", 30)):
        row = _row(b, month)
        assert _d(row["total_eur"]) == bc.eur_for(_d(row["kwh"]), days)
        ev = bc.evaluate_bill({"start": start, "end": end, "billed_kwh": row["kwh"], "amount_due_eur": 1},
                              date(2026, 12, 1))
        assert ev["our_kwh"] == row["kwh"] and ev["our_eur"] == row["total_eur"]


def test_c2_prices_the_served_kwh_not_raw_wh(client):
    _install({"2026-11-01": (5_000_000, False), "2026-12-01": (5_000_000 + 12_349, False)})  # 12.349 -> 12.3 kWh
    nov = _row(_get(client, 2).json(), "2026-11")
    assert nov["kwh"] == 12.3 and nov["energy_eur"] == 2.01  # r2(12.3 x 0.1638); raw 12.349 would give 2.02


def test_c2_divergence_from_energy_cost_is_pinned(client):
    # README: months/cost prices a month once (bill-check rule); /energy/cost rounds per day. Same 30 days of 5850 Wh each.
    from app.energy_cost import build_cost

    _install({"2026-11-01": (5_000_000, False), "2026-12-01": (5_000_000 + 5850 * 30, False)})
    nov = _row(_get(client, 2).json(), "2026-11")
    assert nov["kwh"] == 175.5
    assert (nov["energy_eur"], nov["power_eur"], nov["total_eur"]) == (28.75, 8.5, 37.25)
    assert _d(nov["total_eur"]) == bc.eur_for(Decimal("175.5"), 30)
    days = {"tz": "Europe/Lisbon", "as_of": "x", "days_requested": 30,
            "days": [{"day": f"2026-11-{d:02d}", "wh": 5850, "partial": False, "today": False} for d in range(1, 31)]}
    cost = build_cost(days)["totals"]
    assert (cost["energy_eur"], cost["power_eur"], cost["total_eur"]) == (28.8, 8.5, 37.3)  # per-day rounding: 0.96 x 30
    assert nov["total_eur"] != cost["total_eur"]


# --- C3 statuses: partial / in_progress / pending / unknown (the Q1 default) ---------------------------------
def test_c3_partial_is_priced_and_keeps_its_status(client):
    _install(MIXED)
    octo = _row(_get(client, 4).json(), "2026-10")
    assert octo["status"] == "partial" and octo["days_covered"] == 31 and octo["kwh"] == 200.0
    assert octo["energy_eur"] == 32.76 and octo["power_eur"] == 8.78 and octo["total_eur"] == 41.54


def test_c3_in_progress_prices_days_covered_not_calendar_days(client):
    snaps = {"2026-11-01": (5_000_000, False), "2026-11-10": (5_040_000, False)}
    _install(snaps, as_of=_midnight("2026-11-10", 12 * 3600.0))
    nov = _row(_get(client, 2).json(), "2026-11")
    assert nov["status"] == "in_progress" and nov["days_in_month"] == 30 and nov["days_covered"] == 9
    assert nov["kwh"] == 40.0
    assert nov["energy_eur"] == 6.55 and nov["power_eur"] == 2.55 and nov["total_eur"] == 9.1  # 9 x 0.2833 = 2.5497
    assert nov["power_eur"] != 8.5  # not the 30-day charge


def test_c3_in_progress_on_day_one_covers_zero_days_and_is_null_not_zero(client):
    _install({"2026-12-01": (5_000_000, False)})
    dec = _row(_get(client, 1).json(), "2026-12")
    assert dec["status"] == "in_progress" and dec["days_covered"] == 0 and dec["wh"] == 0
    assert all(dec[k] is None for k in EUR_KEYS)
    b = _get(client, 1).json()
    assert b["totals"]["months_priced"] == 0 and b["totals"]["total_eur"] is None and b["totals"]["kwh"] is None


def test_c3_pending_and_unknown_have_null_eur(client):
    # Oct: no start snap -> unknown "missing snapshot"; Nov: counter decreased -> unknown; Dec: today, no snap yet is
    # not reachable (a snap for today exists), so use a past-month pending: end == today with no end snap.
    _install({"2026-09-01": (5_000_000, False), "2026-11-01": (5_000_000, False),
              "2026-12-01": (4_999_000, False)})
    b = _get(client, 4).json()
    sep, octo, nov = (_row(b, m) for m in ("2026-09", "2026-10", "2026-11"))
    assert sep["status"] == "unknown" and sep["reason"] == "missing snapshot"
    assert octo["status"] == "unknown" and octo["reason"] == "missing snapshot"
    assert nov["status"] == "unknown" and nov["reason"] == "counter decreased"
    for r in (sep, octo, nov):
        assert r["wh"] is None and r["kwh"] is None and all(r[k] is None for k in EUR_KEYS)
    es.reset_for_tests()
    _install({"2026-11-01": (5_000_000, False)}, as_of=_midnight("2026-12-01", 3600.0))
    nov = _row(_get(client, 2).json(), "2026-11")
    assert nov["status"] == "pending" and nov["reason"] is None and all(nov[k] is None for k in EUR_KEYS)


# --- C4 totals -----------------------------------------------------------------------------------------------
def test_c4_totals_are_sums_of_rounded_rows(client):
    _install(MIXED)  # Sep partial 100 kWh, Oct partial 200 kWh, Nov ok 175 kWh, Dec in_progress over 0 days (unpriced)
    b = _get(client, 4).json()
    assert [r["status"] for r in b["months"]] == ["partial", "partial", "ok", "in_progress"]
    rows = [r for r in b["months"] if r["total_eur"] is not None]
    assert [r["month"] for r in rows] == ["2026-09", "2026-10", "2026-11"]
    t = b["totals"]
    assert t == {"months_ok": 1, "months_partial": 2, "months_in_progress": 1, "months_pending": 0,
                 "months_unknown": 0, "months_priced": 3, "months_unpriced": 1,
                 "kwh": 475.0, "energy_eur": 77.81, "power_eur": 25.78, "total_eur": 103.59}
    for k in EUR_KEYS:
        assert _d(t[k]) == sum(_d(r[k]) for r in rows)
    assert _d(t["kwh"]) == sum(_d(r["kwh"]) for r in rows)
    assert _d(t["total_eur"]) == _d(t["energy_eur"]) + _d(t["power_eur"])


def test_c4_sum_of_rounded_rows_differs_from_pricing_the_summed_kwh(client):
    # Three ok months of 100.5 kWh each: each row r2(100.5 x 0.1638) = 16.46 (16.4619); the total is 3 x 16.46 = 49.38,
    # while pricing the summed 301.5 kWh once would give 49.39 (49.3857). The route sums rounded rows.
    _install({"2026-09-01": (5_000_000, False), "2026-10-01": (5_100_500, False), "2026-11-01": (5_201_000, False),
              "2026-12-01": (5_301_500, False)})
    b = _get(client, 4).json()
    assert [r["energy_eur"] for r in b["months"][:3]] == [16.46, 16.46, 16.46]
    assert b["totals"]["energy_eur"] == 49.38 and b["totals"]["months_ok"] == 3
    assert b["totals"]["power_eur"] == float(Decimal("8.50") + Decimal("8.78") + Decimal("8.50"))


def test_c4_no_priced_month_gives_null_totals_not_zero(client):
    _install({"2026-12-01": (5_000_000, False)}, as_of=_midnight("2026-12-01", 3600.0))
    b = _get(client, 2).json()
    t = b["totals"]
    assert t["months_priced"] == 0 and t["months_unpriced"] == 2
    assert (t["kwh"], t["energy_eur"], t["power_eur"], t["total_eur"]) == (None, None, None, None)


# --- C5 parity with /energy/months ----------------------------------------------------------------------------
def test_c5_rows_match_energy_months(client):
    _install(MIXED)
    cost = _get(client, 5).json()
    mon = _get(client, 5, path=MONTHS).json()
    for k in ("tz", "as_of", "as_of_t", "today", "months_requested", "snapshots", "schema_version", "source"):
        assert cost[k] == mon[k], k
    for c, m in zip(cost["months"], mon["months"]):
        for k in ("month", "start_day", "end_day", "days_in_month", "days_covered", "status", "reason", "wh", "kwh"):
            assert c[k] == m[k], (c["month"], k)
    for k in ("months_ok", "months_partial", "months_unknown", "months_pending", "months_in_progress"):
        assert cost["totals"][k] == mon["totals"][k], k


def test_c5_months_route_is_unchanged_and_not_shadowed(client):
    _install(MIXED)
    m = _get(client, 4, path=MONTHS)
    assert m.status_code == 200 and "prices" not in m.json() and set(m.json()["months"][0]) >= {"snap_start", "snap_end"}
    assert _get(client, 4).json()["months"][0].get("snap_start") is None


# --- C6 errors, auth, no 504 -----------------------------------------------------------------------------------
def test_c6_auth_and_precedence(client, monkeypatch):
    _install(MIXED)
    r = client.get(PATH)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = client.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401 and r.json() == {"detail": "Invalid token"}
    assert client.get(PATH, params={"months": 0}).status_code == 401  # 401 before 422
    assert _get(client, 0).status_code == 422
    monkeypatch.delenv("MAGNETO_API_TOKEN", raising=False)
    r = _get(client)
    assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}
    assert client.get(PATH, params={"months": 0}).status_code == 500  # 500 before 422


def test_c6_zone_error_precedes_empty_and_empty_is_503(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Nope/Nope")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-12-09": (1, False)})  # future only: hidden, so still empty
    assert _get(client).json() == {"detail": "no energy snapshots yet"}


def test_c6_no_504_without_live_energy_or_link(client):
    _install(MIXED)
    assert mc.get_last_energy_wh() is None
    r = _get(client, 4)
    assert r.status_code == 200
    assert client.get(COST, headers=H).status_code == 503  # /energy/cost needs a live energy_wh; this route does not


# --- C7 time zones ---------------------------------------------------------------------------------------------
TZ_AS_OF = 1796094000.0  # 2026-12-01T03:00:00+00:00: Lisbon 03:00 and UTC 03:00 on Dec 1, Los Angeles 19:00 on Nov 30


@pytest.mark.parametrize("name,today,offset,cur_status", [
    ("UTC", "2026-12-01", "+00:00", "in_progress"),
    ("Europe/Lisbon", "2026-12-01", "+00:00", "in_progress"),
    ("America/Los_Angeles", "2026-11-30", "-08:00", "in_progress"),
])
def test_c7_tz_cells(client, monkeypatch, name, today, offset, cur_status):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    _install({"2026-10-01": (5_000_000, False), "2026-11-01": (5_100_000, False), "2026-11-30": (5_130_000, False),
              "2026-12-01": (5_140_000, False)}, as_of=TZ_AS_OF, tz=tz)
    b = _get(client, 3).json()
    assert b["tz"] == name and b["today"] == today and b["as_of"].endswith(offset)
    cur = b["months"][-1]
    assert cur["month"] == today[:7] and cur["status"] == cur_status
    octo = _row(b, "2026-10")
    assert octo["status"] == "ok" and octo["energy_eur"] == 16.38 and octo["power_eur"] == 8.78 and octo["total_eur"] == 25.16
    if name == "America/Los_Angeles":  # Dec snapshot is in the local future: hidden, Nov runs to its latest visible snap
        assert b["snapshots"]["last_day"] == "2026-11-30" and cur["days_covered"] == 29 and cur["kwh"] == 30.0
        assert cur["power_eur"] == 8.22 and cur["energy_eur"] == 4.91 and cur["total_eur"] == 13.13  # 29 x 0.2833 = 8.2157
    else:
        assert cur["days_covered"] == 0 and cur["total_eur"] is None  # Dec 1 only: nothing measured yet


@pytest.mark.parametrize("name", ["Europe/Lisbon", "America/Los_Angeles"])
def test_c7_dst_months_are_priced_over_calendar_days(client, monkeypatch, name):
    # Lisbon: DST starts 2026-03-29 (a 23 h day) and ends 2026-10-25 (a 25 h day). Los Angeles: 2026-03-08 and 2026-11-01.
    # days_covered is a date difference, so the month still counts its calendar days and equals bill_check.eur_for.
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    _install({"2026-03-01": (5_000_000, False), "2026-04-01": (5_100_000, False), "2026-10-01": (5_200_000, False),
              "2026-11-01": (5_300_000, False), "2026-12-01": (5_400_000, False)},
             as_of=_midnight("2026-12-02", 12 * 3600.0, tz), tz=tz)
    b = _get(client, 10).json()
    assert b["tz"] == name and b["today"] == "2026-12-02"
    for month, days in (("2026-03", 31), ("2026-10", 31), ("2026-11", 30)):
        row = _row(b, month)
        assert row["status"] == "ok" and row["days_in_month"] == days and row["days_covered"] == days, month
        assert row["kwh"] == 100.0
        assert _d(row["total_eur"]) == bc.eur_for(Decimal("100.0"), days)
    assert (_row(b, "2026-03")["power_eur"], _row(b, "2026-11")["power_eur"]) == (8.78, 8.5)


# --- C8 no side effects ----------------------------------------------------------------------------------------
def test_c8_read_only(client):
    _install(MIXED)
    before = es.get_snapshots()
    es.consume_persist_request()  # clear the flag the seeding set
    for _ in range(3):
        assert _get(client, 4).status_code == 200
    assert es.get_snapshots() == before
    assert es.consume_persist_request() is False
    for verb in (client.post, client.put, client.delete, client.patch):
        assert verb(PATH, headers=H).status_code == 405


# --- C9 pins ---------------------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_c9_version_paths_get_only_and_frozen_files(client):
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = client.get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    assert [p for p in spec["paths"] if "{" in p] == ["/control/sabretooth/relays/{rid}"]  # no path-param route to collide with
    assert {p["name"] for p in spec["paths"][PATH]["get"]["parameters"]} == {"months", "authorization"}
    writes = sorted(r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    for rel, want in SHAS.items():
        assert hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == want, rel
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_c9_module_and_route_are_pure_reads():
    module = (ROOT / "app/energy_months_cost.py").read_bytes()
    assert b"\r" not in module
    text = module.decode("utf-8")
    assert _imported(text) <= {"decimal", "app.bill_check"}
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_months_cost"):main.index('\n@app.get("/telemetry/mystique/energy/midnights")')]
    for blob in (text, route):
        for bad in (".publish(", "aiomqtt", "open(", "save_state", "subscribe", "time.time", "datetime.now"):
            assert bad not in blob, bad
    assert _imported(route) <= {"app.energy_today", "app.energy_snapshots", "app.energy_months", "app.energy_months_cost"}
    # route order: this route sits before midnights and months, so their source-slice tests keep their slices
    assert main.index(f'@app.get("{PATH}")') < main.index('@app.get("/telemetry/mystique/energy/midnights")') < main.index(
        '@app.get("/telemetry/mystique/energy/months")')


def test_c9_tariff_constants_are_the_locked_ones():
    assert bc.EDP_ENERGY_EUR_PER_KWH == Decimal("0.1638") and bc.EDP_POWER_EUR_PER_DAY == Decimal("0.2833")
    from app import energy_months_cost as emc
    assert emc.EDP_ENERGY_EUR_PER_KWH is bc.EDP_ENERGY_EUR_PER_KWH and emc.EDP_POWER_EUR_PER_DAY is bc.EDP_POWER_EUR_PER_DAY


def test_c9_readme_section():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.86 \u2014 GET /telemetry/mystique/energy/months/cost (0.121.0)" in readme
    section = readme[readme.index("## v1.86"):]
    for need in ("over the `months_priced` months only", "leaves those months out (a lower bound for the window)",
                 "`totals.kwh` is an integer when whole", "compare `snapshots.last_day` with `today`",
                 "28.75 + 8.50 = 37.25", "28.80 + 8.50 = 37.30"):
        assert need in section, need
