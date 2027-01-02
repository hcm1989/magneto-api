"""v1.61 — GET /telemetry/mystique/power/stats (paper r4 §7 box tests).

A/B/C/E/F series and D1. In-process only. Dummy bearer. Fake broker on
127.0.0.1 only. No network to 192.168.68.109.
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import math
import os
import random
import sys
import time
from decimal import Decimal, ROUND_HALF_EVEN
from fractions import Fraction
from pathlib import Path

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from fastapi.testclient import TestClient

from app import mqtt_cache as mc
from app import power_stats as ps
from app.main import app
from fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/power/stats"
SOURCE = "magneto-api receive of power_w (live and restored)"
TOPIC = "qe/asteroid-m/mystique/power_w"
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
# Source of the two persist functions at 0745c4f7 (must stay byte-identical).
BUILD_STATE_SHA = "87632da4b17fbd2192f5b37668ae9657655d1cf61b6873df65950ca614a0b5fc"
APPLY_STATE_SHA = "9c024f684078c33e4801188f3a32a38d3a76ee05d16ae0eb659b6d10b4827284"
M = sys.float_info.max
AS_OF = 1794182400.0  # 2026-11-09T00:00:00+00:00 Lisbon WET
MONO = 80_000.0


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


@pytest.fixture(autouse=True)
def _reset():
    mc.reset_for_tests()
    yield
    mc.reset_for_tests()


def _published_1(q: Fraction) -> float:
    """Oracle: nearest tenth of an exact rational, half-even, as a float.

    Independent of ``power_stats``: tenths are counted on the integer numerator
    (no float ``* 10``). Where ``Decimal`` can quantize, it must agree.
    """
    sign = -1 if q < 0 else 1
    aq = -q if q < 0 else q
    quot, rem = divmod(aq.numerator * 10, aq.denominator)
    if rem * 2 > aq.denominator or (rem * 2 == aq.denominator and quot % 2 == 1):
        quot += 1
    out = float(Fraction(sign * quot, 10))
    if abs(q) < Fraction(10**20):
        dec = (Decimal(q.numerator) / Decimal(q.denominator)).quantize(
            Decimal("0.1"), rounding=ROUND_HALF_EVEN
        )
        assert out == float(dec)
    assert math.isfinite(out)
    return out


def _exact_mean(values: list[float]) -> Fraction:
    total = Fraction(0)
    for w in values:
        total += Fraction(w)
    return total / len(values)


def _exact_median(values: list[float]) -> Fraction:
    ascending = sorted(values)
    n = len(ascending)
    mid = n // 2
    if n % 2 == 1:
        return Fraction(ascending[mid])
    return Fraction(ascending[mid - 1]) / 2 + Fraction(ascending[mid]) / 2


def _p95_index(n: int) -> int:
    return (19 * n + 19) // 20 - 1


def _build(samples, **kw):
    defaults = dict(
        as_of_t=AS_OF,
        window_s=3600,
        now_mono=MONO,
        live_at=MONO - 1.0,
        link_down_since=None,
        power_ttl_s=12.0,
        tz=None,
        ring_persist_capable=False,
    )
    defaults.update(kw)
    return ps.build_power_stats(samples, **defaults)


def _dump(body: dict) -> str:
    return json.dumps(body, allow_nan=False)


def _assert_oracle(body: dict, watts: list[float]) -> None:
    assert body["samples"] == len(watts)
    w = body["w"]
    assert w["mean"] == _published_1(_exact_mean(watts))
    assert w["median"] == _published_1(_exact_median(watts))
    ascending = sorted(watts)
    assert w["p95"] == _published_1(Fraction(ascending[_p95_index(len(watts))]))
    assert w["min"] == _published_1(Fraction(min(watts)))
    assert w["max"] == _published_1(Fraction(max(watts)))
    for key in ("min", "max", "mean", "median", "p95"):
        assert math.isfinite(w[key])
    _dump(body)


# --- A ------------------------------------------------------------------------------------
def test_a1_shape_types_rounding(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    monkeypatch.setattr(mc, "_clock", lambda: MONO)
    mc._link_down_since = None
    mc._live_at[mc.POWER_TOPIC] = MONO - 1.9
    mc._power_history.extend(
        [(AS_OF - 10.0, 10.04), (AS_OF - 4.0, 10.05), (AS_OF - 1.9, 10.14)]
    )
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    body = r.json()
    assert set(body) == {
        "schema_version", "source", "topic", "as_of", "as_of_t", "window_s",
        "samples", "coverage", "w", "last", "api_mqtt", "persistence",
    }
    assert body["schema_version"] == 1
    assert body["source"] == SOURCE
    assert body["topic"] == TOPIC
    assert body["as_of"] == "2026-11-09T00:00:00+00:00"
    assert body["as_of_t"] == round(AS_OF, 3) == AS_OF
    assert body["window_s"] == 60 and isinstance(body["window_s"], int)
    assert body["samples"] == 3 and isinstance(body["samples"], int)
    cov = body["coverage"]
    assert set(cov) == {"first_t", "last_t", "span_s", "largest_gap_s"}
    assert cov["first_t"] == round(AS_OF - 10.0, 3)
    assert cov["last_t"] == round(AS_OF - 1.9, 3)
    assert cov["span_s"] == round(8.1, 1) == 8.1
    assert isinstance(cov["largest_gap_s"], float)
    w = body["w"]
    assert set(w) == {"min", "min_t", "max", "max_t", "mean", "median", "p95"}
    _assert_oracle(body, [10.04, 10.05, 10.14])
    assert w["min"] == 10.0 and w["max"] == 10.1  # 10.04 → 10.0, 10.14 → 10.1
    assert isinstance(w["min_t"], float) and isinstance(w["max_t"], float)
    last = body["last"]
    assert set(last) == {"w", "t", "age_s", "live"}
    assert last["w"] == _published_1(Fraction(10.14))
    assert last["t"] == round(AS_OF - 1.9, 3)
    assert last["age_s"] == round(1.9, 1) == 1.9
    assert last["live"] is True
    assert body["api_mqtt"] == {"link": "up", "down_for_s": None}
    assert body["persistence"]["ring_persist_capable"] is False
    assert body["persistence"]["restored_samples_included"] is True
    _dump(body)


def test_a2_min_max_earliest_tie():
    samples = [
        (AS_OF - 40.0, 5.0),  # earliest min
        (AS_OF - 30.0, 9.0),  # earliest max
        (AS_OF - 20.0, 5.0),
        (AS_OF - 10.0, 9.0),
        (AS_OF - 10.0, 8.0),  # same t as the later max; stable order keeps the earlier slot first
    ]
    body = _build(samples, window_s=60)
    assert body["w"]["min"] == 5.0
    assert body["w"]["min_t"] == round(AS_OF - 40.0, 3)
    assert body["w"]["max"] == 9.0
    assert body["w"]["max_t"] == round(AS_OF - 30.0, 3)


def test_a3_mean_median_p95_nearest_rank():
    watts = [float(i) for i in range(1, 20)] + [100.0]  # n=20, index 18 → 19
    assert _p95_index(20) == 18
    samples = [(AS_OF - 40.0 + i, w) for i, w in enumerate(watts)]
    body = _build(samples, window_s=60)
    assert body["samples"] == 20
    assert body["w"]["p95"] == 19.0
    assert body["w"]["median"] == 10.5  # 10 and 11
    assert body["w"]["mean"] == _published_1(_exact_mean(watts)) == 14.5
    _dump(body)


def test_a4_closed_window_boundaries():
    as_of, window = 1000.0, 60
    samples = [
        (as_of - window, 1.0),       # included
        (as_of - window - 0.001, 2.0),  # excluded
        (as_of, 3.0),                # included
        (as_of + 0.001, 4.0),        # excluded
    ]
    body = _build(samples, as_of_t=as_of, window_s=window, live_at=None)
    assert body["samples"] == 2
    assert body["w"]["min"] == 1.0 and body["w"]["max"] == 3.0
    assert body["last"]["w"] == 3.0
    assert _build([(as_of + 1.0, 4.0)], as_of_t=as_of, window_s=window) is None


def test_a5_singleton():
    body = _build([(AS_OF - 3.25, 42.2)], window_s=60, live_at=None)
    assert body["samples"] == 1
    w = body["w"]
    assert w["min"] == w["max"] == w["mean"] == w["median"] == w["p95"] == 42.2
    assert w["min_t"] == w["max_t"] == body["coverage"]["first_t"] == body["coverage"]["last_t"]
    assert w["min_t"] == body["last"]["t"]
    assert body["coverage"]["span_s"] == 0.0
    assert body["coverage"]["largest_gap_s"] is None
    _dump(body)


def test_a6_422_and_401_precedes_422(client):
    assert client.get(PATH + "?window_s=59", headers=H).status_code == 422
    assert client.get(PATH + "?window_s=3601", headers=H).status_code == 422
    assert client.get(PATH + "?window_s=59").status_code == 401
    assert client.get(PATH + "?window_s=3601", headers={"Authorization": "Bearer wrong-on-purpose"}).status_code == 401


# --- B ------------------------------------------------------------------------------------
def test_b1_503_empty(client):
    r = client.get(PATH, headers=H)
    assert r.status_code == 503
    assert r.json() == {"detail": "no power_w history yet"}


def test_b2_503_all_outside_window(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    mc._power_history.extend([(AS_OF - 4000.0, 10.0), (AS_OF + 5.0, 11.0)])
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 503
    assert r.json()["detail"] == "no power_w history yet"


def test_b3_retained_power_w_never_counted(client):
    mc.inject_retain_for_tests("power_w", "250")
    assert len(mc._power_history) == 0
    r = client.get(PATH, headers=H)
    assert r.status_code == 503
    assert r.json()["detail"] == "no power_w history yet"


def test_b4_no_504_while_link_down(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    monkeypatch.setattr(mc, "_clock", lambda: MONO)
    mc._link_down_since = MONO - 40.0
    mc._power_history.append((AS_OF - 5.0, 80.0))
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["api_mqtt"]["link"] == "down"
    assert isinstance(body["api_mqtt"]["down_for_s"], float)
    assert body["api_mqtt"]["down_for_s"] == 40.0
    assert "detail" not in body


def test_b5_unsorted_and_future_t():
    samples = [
        (AS_OF - 1.0, 3.0),
        (AS_OF + 10.0, 999.0),
        (AS_OF - 5.0, 1.0),
        (AS_OF - 3.0, 2.0),
    ]
    body = _build(samples, window_s=60)
    assert body["samples"] == 3
    assert body["w"]["min"] == 1.0 and body["w"]["max"] == 3.0
    assert body["last"]["w"] == 3.0
    assert body["coverage"]["first_t"] == round(AS_OF - 5.0, 3)
    assert body["coverage"]["last_t"] == round(AS_OF - 1.0, 3)
    _assert_oracle(body, [1.0, 2.0, 3.0])


def test_b6_restored_history(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    monkeypatch.setattr(mc, "_clock", lambda: MONO)
    mc.apply_state_payload(
        {"power_history": [[AS_OF - 30.0, 10.0], [AS_OF - 10.0, 25.0]]}
    )
    assert mc.POWER_TOPIC not in mc._live_at
    assert list(mc._power_history) == [(AS_OF - 30.0, 10.0), (AS_OF - 10.0, 25.0)]
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["samples"] == 2
    assert body["last"]["t"] == round(AS_OF - 10.0, 3)
    assert body["last"]["w"] == 25.0
    assert body["last"]["live"] is False
    assert body["persistence"]["restored_samples_included"] is True
    _dump(body)


# --- C ------------------------------------------------------------------------------------
def test_c1_401_no_or_wrong_token(client, monkeypatch):
    r = client.get(PATH)
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    r = client.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    monkeypatch.delenv("MAGNETO_API_TOKEN", raising=False)
    r = client.get(PATH, headers={"Authorization": "Bearer x"})
    assert r.status_code == 500
    assert r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


def test_c2_get_only_writes_unchanged(client):
    assert client.post(PATH, headers=H).status_code == 405
    assert client.put(PATH, headers=H).status_code == 405
    assert client.delete(PATH, headers=H).status_code == 405
    writes = sorted(
        r.path for r in app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]


def test_c3_topics_unchanged_ring_untouched(client, monkeypatch):
    assert len(mc.TOPICS) == 51
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    monkeypatch.setattr(mc, "_clock", lambda: MONO)
    mc._link_down_since = None
    mc._power_history.extend([(AS_OF - 4.0, 1.5), (AS_OF - 2.0, 2.5), (AS_OF - 1.0, 3.5)])
    before = [(t, w) for t, w in mc._power_history]
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200
    after = [(t, w) for t, w in mc._power_history]
    assert after == before
    assert len(after) == len(before) == 3
    src = (ROOT / "app/power_stats.py").read_text(encoding="utf-8")
    cache = (ROOT / "app/mqtt_cache.py").read_text(encoding="utf-8")
    fn = cache[cache.index("async def get_mystique_power_stats_snapshot"):cache.index("\nasync def _set_status")]
    route = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = route[route.index("async def mystique_power_stats"):route.index("\n@app.get(\"/telemetry/mystique/power/recent\")")]
    for blob in (src, fn, route):
        assert ".publish(" not in blob
        assert "aiomqtt" not in blob
    assert "live_age_s(" not in fn and "link_down_for_s(" not in fn
    assert "popleft" not in fn and "_power_history.append" not in fn
    assert fn.count("_clock()") == 1


def test_c4_version_and_path_count(client):
    assert 'version="' + app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    r = client.get("/openapi.json")
    assert r.status_code == 401
    o = client.get("/openapi.json", headers=H).json()
    assert o["info"]["version"] == app.version
    assert len(o["paths"]) == 77
    assert list(o["paths"][PATH]) == ["get"]
    assert "/telemetry/mystique/power/continuity" in o["paths"]


def test_c5_persist_sources_unchanged():
    src = (ROOT / "app/mqtt_cache.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    found = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in (
            "build_state_payload",
            "apply_state_payload",
        ):
            found[node.name] = hashlib.sha256(ast.get_source_segment(src, node).encode()).hexdigest()
    assert found["build_state_payload"] == BUILD_STATE_SHA
    assert found["apply_state_payload"] == APPLY_STATE_SHA
    stats = (ROOT / "app/power_stats.py").read_text(encoding="utf-8")
    assert "build_state_payload" not in stats and "apply_state_payload" not in stats


def test_c_pure_module_has_no_io():
    src = (ROOT / "app/power_stats.py").read_text(encoding="utf-8")
    assert "\r" not in src
    assert "import statistics" not in src and "fsum" not in src
    tree = ast.parse(src)
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module != "__future__":
            imported.append((node.module or "").split(".")[0])
    assert set(imported) <= {"datetime", "fractions"}


# --- E ------------------------------------------------------------------------------------
def test_e1_repeated_maxima():
    for n in range(1, 1801):
        watts = [M] * n
        samples = [(AS_OF - 1000.0 + i * 0.01, M) for i in range(n)]
        body = _build(samples, window_s=3600, live_at=None)
        w = body["w"]
        assert w["mean"] == w["median"] == w["p95"] == w["max"] == M
        assert math.isfinite(w["mean"])
        assert body["samples"] == n
        if n in (1, 3, 1800):
            _dump(body)
            _assert_oracle(body, watts)


def test_e2_mixed_sign_permutations():
    base = [M, -M, 1e308, -1e308, 1.0, -1.0, 0.5, -0.25, 12.5, 0.0]
    expected = _published_1(_exact_mean(base))
    expected_med = _published_1(_exact_median(base))
    rng = random.Random(161)
    seen = []
    for _ in range(24):
        vals = base[:]
        rng.shuffle(vals)
        samples = [(AS_OF - 100.0 + i, w) for i, w in enumerate(vals)]
        body = _build(samples, window_s=3600, live_at=None)
        assert body["samples"] == len(base)
        assert body["w"]["mean"] == expected
        assert body["w"]["median"] == expected_med
        assert math.isfinite(body["w"]["mean"]) and math.isfinite(body["w"]["median"])
        _dump(body)
        seen.append(body["w"]["mean"])
    assert len(set(seen)) == 1


def test_e3_fraction_oracle_and_finite_json():
    vectors = [
        [M, M, M],
        [M, -M],
        [M, -M, 1e308, -1e308, 0.1, -0.1],
        [0.1] * 10,
        [1.0, 2.0, 3.0],
        [sys.float_info.min, 5e-324, -5e-324],
        [-0.05, 0.05, 0.04, 0.06],
        [112.0, 4380.0, 388.0, 402.0],
        [1.25, 1.35, -1.25, -1.35],
    ]
    for watts in vectors:
        samples = [(AS_OF - 50.0 + i, w) for i, w in enumerate(watts)]
        body = _build(samples, window_s=3600, live_at=None)
        _assert_oracle(body, watts)
        assert body["w"]["min"] == _published_1(Fraction(min(watts)))
        assert body["samples"] == len(watts)


# --- F ------------------------------------------------------------------------------------
def test_f1_default_window(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    mc._power_history.append((AS_OF - 100.0, 7.0))
    r = client.get(PATH, headers=H)
    assert r.status_code == 200, r.text
    assert r.json()["window_s"] == 3600
    # A sample older than 3600 s is outside the default window.
    mc._power_history.clear()
    mc._power_history.append((AS_OF - 3600.0 - 1.0, 7.0))
    assert client.get(PATH, headers=H).status_code == 503


def test_f2_non_integer_window(client):
    assert client.get(PATH + "?window_s=60.5", headers=H).status_code == 422


def test_f3_two_sample_gap():
    t0, t1 = AS_OF - 20.0, AS_OF - 8.4
    body = _build([(t0, 1.0), (t1, 2.0)], window_s=60)
    gap = round(t1 - t0, 1)
    assert body["coverage"]["largest_gap_s"] == body["coverage"]["span_s"] == gap


def test_f4_duplicate_timestamp_later_wins():
    t = AS_OF - 5.0
    # Later ring position wins last.w. Insert the smaller watt second.
    body = _build([(t, 4.0), (AS_OF - 8.0, 1.0), (t, 9.0)], window_s=60)
    assert body["last"]["w"] == 9.0
    assert body["last"]["t"] == round(t, 3)
    assert body["samples"] == 3


def test_f5_ttl_boundary_and_disabled(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    monkeypatch.setattr(mc, "_clock", lambda: MONO)
    mc._link_down_since = None
    mc._power_history.append((AS_OF - 2.0, 15.0))

    mc._live_at[mc.POWER_TOPIC] = MONO - 12.0  # age == default ttl
    assert client.get(PATH + "?window_s=60", headers=H).json()["last"]["live"] is True

    mc._live_at[mc.POWER_TOPIC] = MONO - 12.0 - 1e-6  # ttl + ε
    assert client.get(PATH + "?window_s=60", headers=H).json()["last"]["live"] is False

    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "0")
    mc._live_at[mc.POWER_TOPIC] = MONO - 10_000.0
    assert client.get(PATH + "?window_s=60", headers=H).json()["last"]["live"] is True

    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "30")
    monkeypatch.setenv("MAGNETO_POWER_STALE_TTL_S", "-1")
    mc._live_at[mc.POWER_TOPIC] = MONO - 10_000.0
    assert client.get(PATH + "?window_s=60", headers=H).json()["last"]["live"] is True

    monkeypatch.setenv("MAGNETO_POWER_STALE_TTL_S", "0")
    del mc._live_at[mc.POWER_TOPIC]
    assert client.get(PATH + "?window_s=60", headers=H).json()["last"]["live"] is False


def test_f6_permutation_identical_stats():
    pairs = [(AS_OF - 30.0 + i * 3.0, float(i * i) - 4.0) for i in range(8)]
    rng = random.Random(6161)
    shuffled = pairs[:]
    rng.shuffle(shuffled)
    assert shuffled != pairs
    a = _build(pairs, window_s=3600)
    b = _build(shuffled, window_s=3600)
    assert a["w"] == b["w"]
    assert a["coverage"] == b["coverage"]
    assert a["last"] == b["last"]
    assert a["samples"] == b["samples"] == 8


def test_f7_future_sample_keeps_live(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    monkeypatch.setattr(mc, "_clock", lambda: MONO)
    mc._link_down_since = None
    mc._live_at[mc.POWER_TOPIC] = MONO  # age 0, topic is live
    mc._power_history.extend([(AS_OF - 4.0, 10.0), (AS_OF + 30.0, 999.0)])
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["samples"] == 1
    assert body["last"]["w"] == 10.0
    assert body["last"]["live"] is True
    assert body["w"]["max"] == 10.0


def test_f8_clock_read_once(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    calls = {"n": 0}

    def clk():
        calls["n"] += 1
        return MONO

    monkeypatch.setattr(mc, "_clock", clk)
    mc._link_down_since = None
    mc._live_at[mc.POWER_TOPIC] = MONO - 1.0
    mc._power_history.append((AS_OF - 3.0, 6.0))
    calls["n"] = 0
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    assert calls["n"] == 1


def test_f_persist_capable_follows_state_path(client, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: AS_OF)
    mc._power_history.append((AS_OF - 3.0, 6.0))
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    assert client.get(PATH, headers=H).json()["persistence"]["ring_persist_capable"] is False
    monkeypatch.setenv("MAGNETO_STATE_PATH", "/tmp/magneto-api-test-state.json")
    body = client.get(PATH, headers=H).json()
    assert body["persistence"]["ring_persist_capable"] is True
    assert body["persistence"]["restored_samples_included"] is True


# --- D ------------------------------------------------------------------------------------
def test_d1_worker_end_to_end_fake_broker(client, monkeypatch):
    async def _until(pred, timeout=5.0):
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while not pred():
            if loop.time() > end:
                raise AssertionError("timeout waiting for worker")
            await asyncio.sleep(0.001)

    async def run():
        broker = FakeBroker()
        port = await broker.start()
        monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
        monkeypatch.setenv("MQTT_PORT", str(port))
        monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
        monkeypatch.delenv("MQTT_USER", raising=False)
        monkeypatch.delenv("MQTT_PASSWORD", raising=False)
        stop = asyncio.Event()
        worker = asyncio.create_task(mc.mqtt_worker(stop))
        try:
            await asyncio.wait_for(broker.subscribed.wait(), 5)
            await _until(lambda: not mc._link_is_down())
            await broker.publish(TOPIC, "180.5")
            await _until(lambda: len(mc._power_history) == 1)
            return broker
        finally:
            stop.set()
            await broker.drop_clients()
            await asyncio.wait_for(worker, 5)
            await broker.stop()

    broker = asyncio.run(run())
    r = client.get(PATH + "?window_s=60", headers=H)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["schema_version"] == 1
    assert body["samples"] == 1
    assert body["w"]["mean"] == 180.5
    assert body["last"]["live"] is True
    assert body["topic"] == TOPIC
    _dump(body)
    assert broker.counts and broker.total("PUBLISH") == 0, dict(broker.counts)
    assert not any(broker.will_flags.values())
    assert set(broker.counts) == {"magneto-api"}
    assert "192.168.68.109" not in json.dumps(body)
