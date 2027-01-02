"""v1.98 - GET /telemetry/mystique/energy/weeks/cost (paper r1 section 7, review N-1..N-4).

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1, no broker is contacted (MAGNETO_TEST_FAST).
46 of 47 tests here fail on main 6c966c91 (no route, no module, version 0.123.0); test_w5_months_cost_unchanged passes on base by design.
Prices the /energy/weeks rows with the bill-check rule. Totals use months/cost key order, not the
/energy/weeks totals order (review N-1).
"""
from __future__ import annotations

import ast
import hashlib
import os
from datetime import date, datetime, timedelta, timezone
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
TOKEN = "dummy-v198-not-a-token"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/weeks/cost"
WEEKS = "/telemetry/mystique/energy/weeks"
MONTHS_COST = "/telemetry/mystique/energy/months/cost"
COST = "/telemetry/mystique/energy/cost"
LISBON = ZoneInfo("Europe/Lisbon")
EARLY = 1577836800.0  # 2020-01-01, so the 400-day trim never runs while seeding
REF = date(2024, 1, 1)
SHAS = {
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_weeks.py": "1e0ed444b2b5e90d554b8a260d3840a19440b5aea884f1065ed04d4e0b33eae4",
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
BODY_ORDER = ["schema_version", "source", "tz", "as_of", "as_of_t", "today", "weeks_requested", "prices",
              "snapshots", "weeks", "totals"]
ROW_ORDER = ["week", "start_day", "end_day", "days_in_week", "days_covered", "status", "reason", "wh", "kwh",
             "energy_eur", "power_eur", "total_eur"]
# months/cost order, not /energy/weeks (ok, partial, unknown, pending, in_progress). Review N-1.
TOTALS_ORDER = ["weeks_ok", "weeks_partial", "weeks_in_progress", "weeks_pending", "weeks_unknown",
                "weeks_priced", "weeks_unpriced", "kwh", "energy_eur", "power_eur", "total_eur"]
WEEKS_TOTALS_ORDER = ["weeks_ok", "weeks_partial", "weeks_unknown", "weeks_pending", "weeks_in_progress"]
PRICES_ORDER = ["energy_eur_per_kwh", "power_eur_per_day", "source", "vat_included", "rounding"]
EUR_KEYS = ("energy_eur", "power_eur", "total_eur")
ROUNDING = ("per week, half-up to 0.01: energy = kwh x price, power = days_covered x price, "
            "total = energy + power")
# Paper §4.3 worked example. Replayable seed (review N-2): clock Wednesday 2026-12-09 12:00 Europe/Lisbon;
# one snapshot every local day 2026-10-12..2026-12-09, late false. Anchor cumulative Wh; every other day
# copies the previous anchor: 1_000_000 on 2026-10-12, 1_008_000 on 2026-10-19, 1_016_500 on 2026-10-26,
# 1_025_100 on 2026-11-02, 1_033_800 on 2026-11-09, 1_042_600 on 2026-11-16, 1_051_500 on 2026-11-23,
# 1_060_500 on 2026-11-30, 1_069_600 on 2026-12-07, 1_072_200 on 2026-12-09.
WORKED_ANCHORS = (
    ("2026-10-12", 1_000_000),
    ("2026-10-19", 1_008_000),
    ("2026-10-26", 1_016_500),
    ("2026-11-02", 1_025_100),
    ("2026-11-09", 1_033_800),
    ("2026-11-16", 1_042_600),
    ("2026-11-23", 1_051_500),
    ("2026-11-30", 1_060_500),
    ("2026-12-07", 1_069_600),
    ("2026-12-09", 1_072_200),
)


def _at(y, m, d, hh=12, mm=0, ss=0, tz=LISBON) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=tz).timestamp()


AS_OF = _at(2026, 12, 9)  # Wednesday; current week 2026-W50 (Mon 2026-12-07)


def _wh(day: date) -> int:
    n = (day - REF).days
    return 1_000_000 + 1200 * n + n * n


def _dense(first: str, last: str, late: frozenset = frozenset()) -> dict[str, tuple[int, bool]]:
    d0, d1 = date.fromisoformat(first), date.fromisoformat(last)
    out = {}
    while d0 <= d1:
        out[d0.isoformat()] = (_wh(d0), d0.isoformat() in late)
        d0 += timedelta(days=1)
    return out


def _from_anchors(anchors=WORKED_ANCHORS, last="2026-12-09", late: frozenset = frozenset()):
    amap = dict(anchors)
    day = date.fromisoformat(anchors[0][0])
    end = date.fromisoformat(last)
    wh = None
    out = {}
    while day <= end:
        key = day.isoformat()
        if key in amap:
            wh = amap[key]
        out[key] = (wh, key in late)
        day += timedelta(days=1)
    return out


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


def _get(client, weeks=None, headers=H, path=PATH):
    params = {} if weeks is None else {"weeks": weeks}
    return client.get(path, headers=headers, params=params)


def _ok(client, weeks=None, path=PATH):
    r = _get(client, weeks, path=path)
    assert r.status_code == 200, r.text
    return r.json()


def _row(body, label):
    rows = [w for w in body["weeks"] if w["week"] == label]
    assert len(rows) == 1, (label, [w["week"] for w in body["weeks"]])
    return rows[0]


def _eur_null(row):
    assert all(row[k] is None for k in EUR_KEYS), row


# --- W1 shape / range -----------------------------------------------------------------------------------------
def test_w1_shape_and_prices(client):
    _install(_dense("2026-10-12", "2026-12-09"))
    b = _ok(client)
    assert list(b) == BODY_ORDER
    assert b["schema_version"] == 1
    assert b["source"] == "magneto-api Lisbon-midnight energy_wh snapshots"
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-12-09"
    assert b["as_of"] == "2026-12-09T12:00:00+00:00" and b["as_of_t"] == AS_OF
    assert b["weeks_requested"] == 8 and len(b["weeks"]) == 8
    assert list(b["prices"]) == PRICES_ORDER
    assert b["prices"] == {"energy_eur_per_kwh": 0.1638, "power_eur_per_day": 0.2833, "source": "bill_check",
                           "vat_included": False, "rounding": ROUNDING}
    assert b["snapshots"]["first_day"] == "2026-10-12" and b["snapshots"]["last_day"] == "2026-12-09"
    assert [w["week"] for w in b["weeks"]] == [f"2026-W{n}" for n in range(43, 51)]
    for row in b["weeks"]:
        assert list(row) == ROW_ORDER
        assert "snap_start" not in row and "snap_end" not in row
    # N-1: months/cost order, explicitly not the /energy/weeks totals order.
    assert list(b["totals"]) == TOTALS_ORDER
    weeks = _ok(client, path=WEEKS)
    assert list(weeks["totals"]) == WEEKS_TOTALS_ORDER
    assert list(b["totals"])[:5] != list(weeks["totals"])


@pytest.mark.parametrize("weeks", [1, 2, 57])
def test_w1_default_8_and_range(client, weeks):
    _install(_dense("2026-12-01", "2026-12-09"))
    default = _ok(client)
    assert default["weeks_requested"] == 8 and len(default["weeks"]) == 8
    assert default["weeks"][-1]["week"] == "2026-W50"
    got = _ok(client, weeks)
    assert got["weeks_requested"] == weeks and len(got["weeks"]) == weeks
    assert got["weeks"][-1]["week"] == "2026-W50"


@pytest.mark.parametrize("bad", ["0", "58", "-1", "abc", "1.5", "", "1e1"])
def test_w1_bad_weeks_422(client, bad):
    _install(_dense("2026-12-01", "2026-12-09"))
    r = client.get(PATH, headers=H, params={"weeks": bad})
    assert r.status_code == 422, (bad, r.text)
    assert isinstance(r.json()["detail"], list)


def test_w1_lax_parsing(client):
    _install(_dense("2025-11-01", "2026-12-09"))
    accepted = [
        ("?weeks=8.0", 8),
        ("?weeks=08", 8),
        ("?weeks=+8", 8),
        ("?weeks=57.0", 57),
        ("?weeks=+57", 57),
        ("?weeks=3&weeks=5", 5),
        ("?weeks=abc&weeks=5", 5),
        ("?Weeks=3", 8),
    ]
    for raw, want in accepted:
        body = client.get(PATH + raw, headers=H).json()
        assert body["weeks_requested"] == want and len(body["weeks"]) == want, raw
    for value, want in ((" 8", 8), ("8\u00a0", 8), ("\t8", 8), (" 57 ", 57)):
        body = client.get(PATH, headers=H, params={"weeks": value}).json()
        assert body["weeks_requested"] == want and len(body["weeks"]) == want, repr(value)
    rejected = [
        ("0", "greater_than_equal"),
        ("-1", "greater_than_equal"),
        ("58", "less_than_equal"),
        ("8_0", "less_than_equal"),
        ("abc", "int_parsing"),
        ("1.5", "int_parsing"),
        ("8.5", "int_parsing"),
        ("", "int_parsing"),
        ("1e1", "int_parsing"),
    ]
    for value, kind in rejected:
        r = client.get(PATH, headers=H, params={"weeks": value})
        assert r.status_code == 422, value
        err = r.json()["detail"][0]
        assert err["loc"] == ["query", "weeks"] and err["type"] == kind, (value, err["type"])


# --- W2 rounding ----------------------------------------------------------------------------------------------
def test_w2_half_up_per_term(client):
    # W48 175.0 kWh -> 28.67 (float round() is 28.66). W49 75.0 kWh -> 12.29 (half-even is 12.28).
    _install({"2026-11-23": (5_000_000, False), "2026-11-30": (5_175_000, False),
              "2026-12-07": (5_250_000, False)}, as_of=AS_OF)
    b = _ok(client, 4)
    big = _row(b, "2026-W48")
    assert big["status"] == "ok" and big["kwh"] == 175.0 and big["days_covered"] == 7
    assert (big["energy_eur"], big["power_eur"], big["total_eur"]) == (28.67, 1.98, 30.65)
    assert round(175.0 * 0.1638, 2) == 28.66
    small = _row(b, "2026-W49")
    assert small["kwh"] == 75.0 and small["days_covered"] == 7
    assert (small["energy_eur"], small["power_eur"], small["total_eur"]) == (12.29, 1.98, 14.27)
    assert Decimal("75.0") * Decimal("0.1638") == Decimal("12.285")
    assert Decimal("12.285").quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN) == Decimal("12.28")


def test_w2_total_is_sum_of_rounded_terms(client):
    # 0.2 kWh over 7 days: energy 0.03276 -> 0.03, power 1.9831 -> 1.98; sum of rounded terms 2.01.
    # Rounding the raw sum 2.01586 gives 2.02.
    _install({"2026-11-30": (5_000_000, False), "2026-12-07": (5_000_200, False)}, as_of=AS_OF)
    row = _row(_ok(client, 2), "2026-W49")
    energy, power = Decimal("0.2") * Decimal("0.1638"), Decimal(7) * Decimal("0.2833")
    assert (energy, power) == (Decimal("0.03276"), Decimal("1.9831"))
    assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (0.03, 1.98, 2.01)
    assert _d(row["total_eur"]) == _d(row["energy_eur"]) + _d(row["power_eur"])
    assert row["total_eur"] != float((energy + power).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def test_w2_prices_served_kwh_not_raw_wh(client):
    _install({"2026-11-30": (5_000_000, False), "2026-12-07": (5_000_000 + 12_349, False)}, as_of=AS_OF)
    row = _row(_ok(client, 2), "2026-W49")
    assert row["wh"] == 12_349 and row["kwh"] == 12.3 and row["energy_eur"] == 2.01  # raw 12.349 would be 2.02
    assert _d(row["energy_eur"]) != (Decimal(12_349) / Decimal(1000) * Decimal("0.1638")).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP)


def test_w2_row_equals_eur_for_and_bill_check_our_eur(client):
    _install({"2026-11-23": (5_000_000, False), "2026-11-30": (5_175_000, False),
              "2026-12-07": (5_250_000, False)}, as_of=AS_OF)
    b = _ok(client, 4)
    for label, start, end in (("2026-W48", "2026-11-23", "2026-11-29"), ("2026-W49", "2026-11-30", "2026-12-06")):
        row = _row(b, label)
        assert row["status"] == "ok" and row["days_covered"] == 7
        assert _d(row["total_eur"]) == bc.eur_for(_d(row["kwh"]), 7)
        ev = bc.evaluate_bill({"start": start, "end": end, "billed_kwh": row["kwh"], "amount_due_eur": 1},
                              date(2026, 12, 9))
        assert ev["our_kwh"] == row["kwh"] and ev["our_eur"] == row["total_eur"]


def test_w2_divergence_from_energy_cost_pinned(client):
    # 7 days of 150 Wh: served week is 1.050 -> 1.1 kWh, priced once (0.18 + 1.98 = 2.16).
    # /energy/cost rounds each day (0.02 x 7) + 1.98 = 2.12.
    from app.energy_cost import build_cost

    _install({"2026-11-30": (1_000_000, False), "2026-12-07": (1_001_050, False)}, as_of=_at(2026, 12, 7, 12))
    row = _row(_ok(client, 2), "2026-W49")
    assert row["status"] == "ok" and row["kwh"] == 1.1 and row["days_covered"] == 7
    assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (0.18, 1.98, 2.16)
    assert _d(row["total_eur"]) == bc.eur_for(Decimal("1.1"), 7)
    days = {"tz": "Europe/Lisbon", "as_of": "x", "days_requested": 7,
            "days": [{"day": (date(2026, 11, 30) + timedelta(days=i)).isoformat(), "wh": 150,
                      "partial": False, "today": False} for i in range(7)]}
    cost = build_cost(days)["totals"]
    assert (cost["energy_eur"], cost["power_eur"], cost["total_eur"]) == (0.14, 1.98, 2.12)
    assert row["total_eur"] != cost["total_eur"]


# --- W3 status ------------------------------------------------------------------------------------------------
def test_w3_ok_priced(client):
    _install({"2026-11-30": (1_000_000, False), "2026-12-07": (1_010_000, False)}, as_of=_at(2026, 12, 7, 12))
    b = _ok(client, 2)
    row = _row(b, "2026-W49")
    assert row["status"] == "ok" and row["reason"] is None and row["days_covered"] == 7 and row["kwh"] == 10.0
    assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (1.64, 1.98, 3.62)
    assert b["totals"]["kwh"] == 10 and isinstance(b["totals"]["kwh"], int)
    assert b["totals"]["weeks_priced"] == 1


def test_w3_zero_kwh_week_priced_power_only(client):
    _install({"2026-11-30": (5_000_000, False), "2026-12-07": (5_000_000, False)}, as_of=AS_OF)
    row = _row(_ok(client, 2), "2026-W49")
    assert row["status"] == "ok" and row["wh"] == 0 and row["kwh"] == 0.0 and row["days_covered"] == 7
    assert row["energy_eur"] == 0.0 and row["energy_eur"] is not None
    assert (row["power_eur"], row["total_eur"]) == (1.98, 1.98)


def test_w3_partial_priced_keeps_status(client):
    snaps = _dense("2026-11-23", "2026-12-09")
    snaps["2026-11-30"] = (snaps["2026-11-30"][0], True)  # late boundary shared by W48 and W49
    _install(snaps)
    b = _ok(client)
    for label in ("2026-W48", "2026-W49"):
        row = _row(b, label)
        assert row["status"] == "partial" and row["days_covered"] == 7 and row["kwh"] is not None
        assert row["energy_eur"] is not None and row["power_eur"] == 1.98
        assert _d(row["total_eur"]) == bc.eur_for(_d(row["kwh"]), 7)


def test_w3_in_progress_prices_days_covered_not_7(client):
    _install({"2026-12-07": (1_000_000, False), "2026-12-09": (1_002_600, False)}, as_of=AS_OF)
    row = _row(_ok(client, 1), "2026-W50")
    assert row["status"] == "in_progress" and row["days_in_week"] == 7 and row["days_covered"] == 2
    assert row["kwh"] == 2.6
    assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (0.43, 0.57, 1.00)
    assert row["power_eur"] != 1.98  # not 7 days
    assert row["power_eur"] != 0.85  # not days_covered + 1
    assert row["power_eur"] != 0.28  # not days_covered - 1


def test_w3_in_progress_on_monday_days_covered_0_null_not_zero(client):
    _install({"2026-12-07": (1_000_000, False)}, as_of=_at(2026, 12, 7, 1, 0))
    b = _ok(client, 1)
    row = _row(b, "2026-W50")
    assert row["status"] == "in_progress" and row["days_covered"] == 0 and row["wh"] == 0 and row["kwh"] == 0.0
    _eur_null(row)
    assert b["totals"]["weeks_priced"] == 0 and b["totals"]["total_eur"] is None and b["totals"]["kwh"] is None


def test_w3_pending_and_unknown_null(client):
    # Monday 00:05, store through Sunday: W49 and W50 pending.
    _install(_dense("2026-11-01", "2026-12-06"), as_of=_at(2026, 12, 7, 0, 5))
    b = _ok(client, 2)
    for label in ("2026-W49", "2026-W50"):
        row = _row(b, label)
        assert row["status"] == "pending" and row["reason"] is None and row["wh"] is None
        _eur_null(row)
        assert row["power_eur"] != 1.98  # pending is not priced with power only
    # Missing Monday 2026-11-16: W46 and W47 unknown / missing snapshot.
    es.reset_for_tests()
    snaps = _dense("2026-10-12", "2026-12-09")
    del snaps["2026-11-16"]
    _install(snaps)
    b = _ok(client)
    for label in ("2026-W46", "2026-W47"):
        row = _row(b, label)
        assert (row["status"], row["reason"], row["wh"]) == ("unknown", "missing snapshot", None)
        _eur_null(row)
    # Reset on 2026-10-28: W44 unknown / counter decreased.
    es.reset_for_tests()
    snaps = _dense("2026-10-12", "2026-12-09")
    snaps["2026-10-28"] = (snaps["2026-10-27"][0] - 1000, False)
    _install(snaps)
    row = _row(_ok(client), "2026-W44")
    assert (row["status"], row["reason"], row["wh"]) == ("unknown", "counter decreased", None)
    _eur_null(row)


# --- W4 totals ------------------------------------------------------------------------------------------------
def test_w4_sums_of_rounded_rows(client):
    """Paper §4.3 table, from WORKED_ANCHORS (review N-2)."""
    _install(_from_anchors())
    b = _ok(client)
    assert b["snapshots"] == {"count": 59, "first_day": "2026-10-12", "last_day": "2026-12-09", "retention_days": 400}
    expect = [
        ("2026-W43", "ok", 7, 8.5, 1.39, 1.98, 3.37),
        ("2026-W44", "ok", 7, 8.6, 1.41, 1.98, 3.39),
        ("2026-W45", "ok", 7, 8.7, 1.43, 1.98, 3.41),
        ("2026-W46", "ok", 7, 8.8, 1.44, 1.98, 3.42),
        ("2026-W47", "ok", 7, 8.9, 1.46, 1.98, 3.44),
        ("2026-W48", "ok", 7, 9.0, 1.47, 1.98, 3.45),
        ("2026-W49", "ok", 7, 9.1, 1.49, 1.98, 3.47),
        ("2026-W50", "in_progress", 2, 2.6, 0.43, 0.57, 1.00),
    ]
    assert len(b["weeks"]) == len(expect)
    for row, (label, status, days, kwh, energy, power, total) in zip(b["weeks"], expect):
        assert (row["week"], row["status"], row["days_covered"], row["kwh"]) == (label, status, days, kwh)
        assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (energy, power, total)
    assert list(b["totals"]) == TOTALS_ORDER
    assert b["totals"] == {"weeks_ok": 7, "weeks_partial": 0, "weeks_in_progress": 1, "weeks_pending": 0,
                           "weeks_unknown": 0, "weeks_priced": 8, "weeks_unpriced": 0,
                           "kwh": 64.2, "energy_eur": 10.52, "power_eur": 14.43, "total_eur": 24.95}
    assert isinstance(b["totals"]["kwh"], float)
    for key in EUR_KEYS:
        assert _d(b["totals"][key]) == sum(_d(row[key]) for row in b["weeks"])
    assert _d(b["totals"]["kwh"]) == sum(_d(row["kwh"]) for row in b["weeks"])
    assert _d(b["totals"]["total_eur"]) == _d(b["totals"]["energy_eur"]) + _d(b["totals"]["power_eur"])


def test_w4_sum_of_rounded_rows_differs_from_pricing_summed_kwh(client):
    # Three ok weeks of 100.5 kWh: each r2(100.5 x 0.1638) = 16.46; the total is 49.38.
    # Pricing the summed 301.5 kWh once is 49.39. Power 3 x 1.98 = 5.94, not r2(21 x 0.2833) = 5.95.
    _install({"2026-11-16": (5_000_000, False), "2026-11-23": (5_100_500, False),
              "2026-11-30": (5_201_000, False), "2026-12-07": (5_301_500, False)}, as_of=_at(2026, 12, 7, 12))
    b = _ok(client, 4)
    priced = [r for r in b["weeks"] if r["total_eur"] is not None]
    assert [r["week"] for r in priced] == ["2026-W47", "2026-W48", "2026-W49"]
    assert [r["energy_eur"] for r in priced] == [16.46, 16.46, 16.46]
    assert b["totals"]["weeks_priced"] == 3 and b["totals"]["weeks_ok"] == 3
    assert b["totals"]["energy_eur"] == 49.38
    assert b["totals"]["power_eur"] == 5.94
    assert _d(b["totals"]["energy_eur"]) != (Decimal("301.5") * Decimal("0.1638")).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP)


def test_w4_no_priced_week_null_totals(client):
    _install({"2026-12-07": (1_000_000, False)}, as_of=_at(2026, 12, 7, 1, 0))
    t = _ok(client, 2)["totals"]
    assert t["weeks_priced"] == 0 and t["weeks_unpriced"] == 2
    assert (t["kwh"], t["energy_eur"], t["power_eur"], t["total_eur"]) == (None, None, None, None)


def test_w4_unpriced_counted(client):
    _install({"2026-11-30": (1_000_000, False), "2026-12-07": (1_010_000, False)}, as_of=_at(2026, 12, 7, 12))
    t = _ok(client, 3)["totals"]
    assert t["weeks_ok"] == 1 and t["weeks_unknown"] == 1 and t["weeks_in_progress"] == 1
    assert t["weeks_priced"] == 1 and t["weeks_unpriced"] == 2
    assert t["kwh"] == 10 and t["energy_eur"] == 1.64 and t["power_eur"] == 1.98 and t["total_eur"] == 3.62


# --- W5 parity ------------------------------------------------------------------------------------------------
def test_w5_rows_match_energy_weeks(client):
    _install(_from_anchors())
    cost = _ok(client)
    mon = _ok(client, path=WEEKS)
    for key in ("tz", "as_of", "as_of_t", "today", "weeks_requested", "snapshots", "schema_version", "source"):
        assert cost[key] == mon[key], key
    for c, m in zip(cost["weeks"], mon["weeks"]):
        for key in ("week", "start_day", "end_day", "days_in_week", "days_covered", "status", "reason", "wh", "kwh"):
            assert c[key] == m[key], (c["week"], key)
        assert "snap_start" in m and "snap_start" not in c
    for key in ("weeks_ok", "weeks_partial", "weeks_unknown", "weeks_pending", "weeks_in_progress"):
        assert cost["totals"][key] == mon["totals"][key], key


def test_w5_weeks_route_unchanged_and_not_shadowed(client):
    _install(_dense("2026-11-01", "2026-12-09"))
    weeks = client.get(WEEKS, headers=H)
    assert weeks.status_code == 200
    body = weeks.json()
    assert "prices" not in body and "energy_eur" not in body["weeks"][0]
    assert set(body["weeks"][0]) >= {"snap_start", "snap_end"}
    cost = _ok(client)
    assert cost["weeks"][0].get("snap_start") is None and "snap_end" not in cost["weeks"][0]
    assert client.get(WEEKS + "/kwh", headers=H).status_code == 404


def test_w5_months_cost_unchanged(client):
    _install(_dense("2026-10-01", "2026-12-09"))
    r = client.get(MONTHS_COST, headers=H, params={"months": 3})
    assert r.status_code == 200, r.text
    body = r.json()
    assert "months" in body and "weeks" not in body and "weeks_requested" not in body
    assert body["prices"]["rounding"].startswith("per month")
    assert body["prices"]["energy_eur_per_kwh"] == 0.1638


# --- W6 errors ------------------------------------------------------------------------------------------------
def test_w6_auth_and_precedence(client, monkeypatch):
    _install(_dense("2026-12-01", "2026-12-09"))
    r = client.get(PATH)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = client.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401 and r.json() == {"detail": "Invalid token"}
    assert r.headers.get("www-authenticate") == "Bearer"
    assert client.get(PATH, params={"weeks": 0}).status_code == 401  # 401 before 422
    assert _get(client, 0).status_code == 422
    monkeypatch.delenv("MAGNETO_API_TOKEN", raising=False)
    r = _get(client)
    assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}
    assert client.get(PATH, params={"weeks": "abc"}).status_code == 500  # 500 before 422


def test_w6_zone_before_empty_after_422(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_TZ", "Nope/Nope")
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "timezone unavailable"}
    assert _get(client, 58).status_code == 422  # 422 before either 503
    assert _get(client, 0).status_code == 422


def test_w6_empty_and_future_only_503(client):
    r = _get(client)
    assert r.status_code == 503 and r.json() == {"detail": "no energy snapshots yet"}
    _install({"2026-12-16": (1, False)})  # future only: hidden, so still empty
    assert _get(client).status_code == 503
    assert _get(client).json() == {"detail": "no energy snapshots yet"}


def test_w6_no_504_link_down_or_no_live_energy(client, monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _install(_dense("2026-12-01", "2026-12-09"))
    mc._link_down_since = 1.0
    assert mc.get_last_energy_wh() is None
    assert _get(client).status_code == 200
    assert client.get(COST, headers=H).status_code == 503  # /energy/cost needs a live energy_wh; this route does not


def test_w6_neighbour_paths_404(client):
    _install(_dense("2026-12-01", "2026-12-09"))
    assert _get(client).status_code == 200
    for path in ("/telemetry/mystique/energy/weeks/eur", "/telemetry/mystique/energy/week/cost"):
        assert client.get(path, headers=H).status_code == 404, path


# --- W7 time --------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("label,monday,hours", [
    ("2026-W13", date(2026, 3, 23), 167.0),
    ("2026-W43", date(2026, 10, 19), 169.0),
])
def test_w7_dst_weeks_priced_over_7_days(client, label, monday, hours):
    nxt = monday + timedelta(days=7)
    snaps = {}
    wh = 5_000_000
    day = monday
    while day <= nxt:
        snaps[day.isoformat()] = (wh, False)
        wh += 25_000
        day += timedelta(days=1)
    wed = nxt + timedelta(days=2)
    _install(snaps, as_of=_at(wed.year, wed.month, wed.day))
    row = _row(_ok(client, 2), label)
    start = datetime(monday.year, monday.month, monday.day, tzinfo=LISBON)
    end = datetime(nxt.year, nxt.month, nxt.day, tzinfo=LISBON)
    assert (end.timestamp() - start.timestamp()) / 3600 == hours
    assert row["status"] == "ok" and row["days_covered"] == 7 and row["days_in_week"] == 7
    assert row["kwh"] == 175.0
    assert (row["energy_eur"], row["power_eur"], row["total_eur"]) == (28.67, 1.98, 30.65)


TZ_AS_OF = datetime(2026, 12, 9, 3, 0, tzinfo=timezone.utc).timestamp()


@pytest.mark.parametrize("name,today,offset,days_covered,kwh,power", [
    ("UTC", "2026-12-09", "+00:00", 2, 2.6, 0.57),
    ("Europe/Lisbon", "2026-12-09", "+00:00", 2, 2.6, 0.57),
    ("America/Los_Angeles", "2026-12-08", "-08:00", 1, 1.0, 0.28),
])
def test_w7_tz_cells(client, monkeypatch, name, today, offset, days_covered, kwh, power):
    monkeypatch.setenv("MAGNETO_TZ", name)
    tz = ZoneInfo(name)
    _install({"2026-11-30": (993_000, False), "2026-12-07": (1_000_000, False),
              "2026-12-08": (1_001_000, False), "2026-12-09": (1_002_600, False)}, as_of=TZ_AS_OF, tz=tz)
    b = _ok(client, 2)
    assert b["tz"] == name and b["today"] == today and b["as_of"].endswith(offset)
    cur = b["weeks"][-1]
    assert cur["week"] == "2026-W50" and cur["status"] == "in_progress"
    assert cur["days_covered"] == days_covered and cur["kwh"] == kwh and cur["power_eur"] == power
    prev = _row(b, "2026-W49")
    assert prev["status"] == "ok" and prev["kwh"] == 7.0
    assert (prev["energy_eur"], prev["power_eur"], prev["total_eur"]) == (1.15, 1.98, 3.13)


def test_w7_summer_as_of_offset(client):
    _install({"2026-07-13": (1_000_000, False), "2026-07-15": (1_002_000, False)}, as_of=_at(2026, 7, 15, 12))
    b = _ok(client, 1)
    assert b["tz"] == "Europe/Lisbon" and b["today"] == "2026-07-15"
    assert b["as_of"] == "2026-07-15T12:00:00+01:00"


# --- W8 read-only ---------------------------------------------------------------------------------------------
def test_w8_read_only(client):
    _install(_dense("2026-11-01", "2026-12-09"))
    before = es.get_snapshots()
    es.consume_persist_request()
    for _ in range(3):
        assert _get(client).status_code == 200
    assert es.get_snapshots() == before
    assert es.consume_persist_request() is False
    for verb in (client.post, client.put, client.delete, client.patch):
        assert verb(PATH, headers=H).status_code == 405


def test_w8_one_store_read_and_one_clock_read(client, monkeypatch):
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


# --- W9 pins --------------------------------------------------------------------------------------------------
def _imported(src: str) -> set[str]:
    mods: set[str] = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            mods.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_w9_version_paths_get_only_and_frozen_files(client):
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


def test_w9_module_and_route_are_pure_reads():
    module = (ROOT / "app/energy_weeks_cost.py").read_bytes()
    assert b"\r" not in module
    text = module.decode("utf-8")
    assert _imported(text) <= {"decimal", "app.bill_check"}
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def mystique_weeks_cost"):main.index('\n@app.get("/telemetry/mystique/energy/weeks")')]
    for blob in (text, route):
        for bad in (".publish(", "aiomqtt", "open(", "save_state", "subscribe", "time.time", "datetime.now"):
            assert bad not in blob, bad
    assert _imported(route) <= {"app.energy_today", "app.energy_snapshots", "app.energy_weeks", "app.energy_weeks_cost"}
    assert main.index('@app.get("/telemetry/mystique/energy/bill-check")') < main.index(
        '@app.get("/telemetry/mystique/energy/weeks/cost")') < main.index('@app.get("/telemetry/mystique/energy/weeks")')
    name = "mystique_weeks_cost"
    for other in ("mystique_iso_weeks", "mystique_window_kwh", "mystique_months_cost", "mystique_energy_months",
                  "mystique_energy_midnights", "mystique_energy_bill_check"):
        assert not name.startswith(other) and not other.startswith(name)


def test_w9_tariff_constants_are_the_locked_ones():
    assert bc.EDP_ENERGY_EUR_PER_KWH == Decimal("0.1638") and bc.EDP_POWER_EUR_PER_DAY == Decimal("0.2833")
    from app import energy_weeks_cost as ewc
    assert ewc.EDP_ENERGY_EUR_PER_KWH is bc.EDP_ENERGY_EUR_PER_KWH
    assert ewc.EDP_POWER_EUR_PER_DAY is bc.EDP_POWER_EUR_PER_DAY


def test_w9_readme_section():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.98 \u2014 GET /telemetry/mystique/energy/weeks/cost (0.124.0)" in readme
    section = readme[readme.index("## v1.98"):]
    for need in (
        "months/cost order, not the `/energy/weeks` totals order",
        "`weeks_ok`, `weeks_partial`, `weeks_in_progress`, `weeks_pending`, `weeks_unknown`",
        "1_000_000 on 2026-10-12",
        "1_072_200 on 2026-12-09",
        "every other day copies the previous anchor",
        "64.2 kWh, 10.52, 14.43, 24.95",
        ".github/workflows/ci.yml:31-49",
        "Mystique (ESP-01 + Countis E03)",
        "Sabretooth relays",
        "Mosquitto",
        "Home Assistant",
        "Apocalypse",
        "untouched/unpowered",
        "POST /control/sabretooth/relays/{rid}",
        "stays unused",
        "`pyproject.toml` stays 0.11.0",
        "28.67",
        "null, never 0.00",
        "a lower bound for the window",
        "no MQTT",
        "62 -> 63",
        "167 h",
        "169 h",
    ):
        assert need in section, need
    # v1.95 history keeps 0.123.0 and "no EUR".
    assert "## v1.95 \u2014 GET /telemetry/mystique/energy/weeks (0.123.0)" in readme
