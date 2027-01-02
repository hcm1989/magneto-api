"""v1.110 - GET /telemetry/sabretooth/dht/history.

In-process only (TestClient). Dummy bearer. MQTT_HOST 127.0.0.1. Fake broker
end-to-end stays on loopback. Covers M1..M24 plus Teca N-1..N-3.
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import inspect
import json
import math
import os
import time
from datetime import datetime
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

from app import dht_history as dh
from app import energy_today as et
from app import main as api
from app import mqtt_cache as mc
from fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/sabretooth/dht/history"
STATS = "/telemetry/sabretooth/dht/stats"
TEMP = "qe/asteroid-m/sabretooth/dht/temperature"
HUM = "qe/asteroid-m/sabretooth/dht/humidity"
POWER = "qe/asteroid-m/mystique/power_w"
LISBON = ZoneInfo("Europe/Lisbon")
WALL = 1798023600.125  # sub-second stamp used by M10
MONO = 50_000.0
TOP_KEYS = [
    "schema_version", "source", "as_of", "as_of_t", "window_s", "covered_s",
    "complete", "truncated", "counter", "api_mqtt", "last", "temperature_c",
    "humidity_pct", "ring",
]
FIELD_KEYS = ["count", "min", "max", "last", "samples"]
LAST_KEYS = ["temperature_c", "humidity_pct", "last_live_at", "last_live_at_t", "age_s"]
RING_KEYS = ["cap", "kept_temperature_c", "kept_humidity_pct", "truncated_24h"]
FROZEN = {
    "app/__init__.py": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "app/auth.py": "d89d4dd8d24ed09b5d58960826e8ec40cd05d977d357294f9be056fbcfa5c833",
    "app/bill_check.py": "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a",
    "app/energy_cost.py": "80cec9775874f7d26ef9bce49268a737d66be52f17f18d17a89e84f94c7b9841",
    "app/energy_daily.py": "2740d6a048010eebe3ec181a6c2cdf67e88214b0ae79bbe889b84ee6208e4fa4",
    "app/energy_daily_cost.py": "42dfad5abee316f7dbca6eaeef19529a85755f3b2b3cd83570fa71e975c27549",
    "app/energy_days.py": "d1f67413901ff570630cb5174715279b13e15325b8c41ba9209835667903810b",
    "app/energy_hours.py": "11ef02b7b5c558d9f0ec90fa290e5b871e604f34f3d8dd81e0761e710d7e10dd",
    "app/energy_midnights.py": "14d707fb18a3381bf3e3cd11a6ba467a405da1d46320aee372108c130801b02c",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/energy_months_cost.py": "9e98a340d2e58a92452d2e27cf89ca56924618c39d4d5108070183ddd09a6761",
    "app/energy_snapshot.py": "d0c93f9008356b0801d3aa80fb53a157d0b95e8b298c15b031594ac761aedd05",
    "app/energy_snapshots.py": "96f9d5ead56bc62f697841b7845af5dfd3665f84f1b0fc3349e34ba9073dccb1",
    "app/energy_today.py": "1deac6c68535a2ec3df88ca2bb8b6fce24b77bf884b472b5dbae18c3a0dda078",
    "app/energy_weeks.py": "1e0ed444b2b5e90d554b8a260d3840a19440b5aea884f1065ed04d4e0b33eae4",
    "app/energy_weeks_cost.py": "de4ffdf6ef7d73ecaf9851230a1e1ca3826c42fadb161d4ed54299047a9c8f33",
    "app/energy_window.py": "f19d78e973230b4ea15e7974a8124eda9becf3d23410561da64c3a3fc895288b",
    "app/energy_window_cost.py": "6ba02582e491b912bb66f5aaf8dd809c52cec8328d9a84fc12e80acd612c0d1f",
    "app/leaf_health.py": "e18a759123b6cec158ab50a50d5318301c778e4f05d5e135fdc94c0d8b538096",
    "app/loadshed.py": "9069a0a4a36e79c95976e4805052b7c63bb70b1db58795a0a6ebb3368fb376a7",
    "app/loadshed_config.py": "10e6cc56dd5af49ddc497518cc81a6d1714cb1a2d4302a4f5cf2d51dfedf4462",
    "app/loadshed_summary.py": "8b59f7ac17e0b7dd636bc89dc59d7b73d53d37d2b0b0b5e7a2bf58e20d0f48ca",
    "app/mqtt_cache.py": "618cae7750ec2e2e4d797c9b7c5b3ed0fa0fb578923ada9ba869c73f959ef148",
    "app/mqtt_subscribe_only.py": "6212bb247e490f28c0fa33d74a4826e572654c29abece9a85f1be171fe007cdd",
    "app/mystique_continuity.py": "6c8e68b6011a5d1b6f53463e024018c830dfffe6cd1216008078dbd2fbceb0fd",
    "app/power_peak.py": "14fdaef41cfdaa09b884615d06672bb5c2349b92a22a88c8afd4f891ff15c22b",
    "app/power_stats.py": "d2c46f8a8e0cb234b4c6a80d3669a80b1c99a202286badd5bdf6563464dbc214",
    "app/relay_command.py": "c60724f823dd7a9adc7490b5c3d07982eb8815504bc647497213bd23a9f139fc",
    "app/sabretooth_link.py": "165aa8ed51da7849d529629009091638e35d9cecb8ec8502ee9ac506d20dcab1",
    "app/state_persist.py": "c711e01e5088a11778b5707693cee17c8bcd0c8a30addcc0a94db0459f55ab4e",
    "pyproject.toml": "48acd09eab6cac7ef7d2a6710f8beb7c39c914a9532e41421245172ad2912531",
    "requirements.txt": "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de",
    "requirements-dev.txt": "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97",
    "pytest.ini": "b160d82f7811555051f8966d8e02750a985227c1d022208c784e606946f2eada",
    ".env.example": "0fe7f0b143004c45213a12e88cff9025a8ee1bc9ed35d1e6365376f0678d8ba6",
    ".gitignore": "ddd13ae5dd759140cb12f7e02bc22f7d7415e78f56b83db6486105d023528689",
    ".github/workflows/ci.yml": "66c2f743fa31ce04a48069e8fe2c356826dfeeaf880eccff2c9f112a04061378",
    "deploy/magneto-api.service": "9b4232619154bc8b05ba0be62408ecd7de1baed3f5899f61d9b7146c7522689b",
    "deploy/magneto-loadshed.example.json": "c56c7ba8eff4ff3cae79f3581b3aec15e911be98ab449a9341e6e8f288a39a45",
}


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("MQTT_PORT", "1")
    monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    mc.reset_for_tests()
    et.reset_for_tests()
    yield
    mc.reset_for_tests()
    et.reset_for_tests()


def _client():
    return TestClient(api.app)


def _freeze(monkeypatch, mono=MONO, wall=WALL):
    monkeypatch.setattr(mc, "_clock", lambda: mono)
    monkeypatch.setattr(time, "time", lambda: wall)
    mc._dht_stats.start_mono = mono - 10_000.0
    mc._dht_stats.start_wall = wall - 10_000.0
    mc._link_down_since = None


def _put(field, mono, wall, value):
    mc._dht_stats.rings[field].append((float(mono), float(wall), float(value)))


def _build(**kw):
    defaults = dict(
        temperature_ring=(),
        humidity_ring=(),
        dropped_mono={"temperature_c": None, "humidity_pct": None},
        start_mono=MONO - 10_000.0,
        start_wall=WALL - 10_000.0,
        cap=10800,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=None,
        grace_s=15.0,
        tz=LISBON,
        window_s=3600,
    )
    defaults.update(kw)
    temp = defaults.pop("temperature_ring")
    hum = defaults.pop("humidity_ring")
    dropped = defaults.pop("dropped_mono")
    return dh.build_dht_history(temp, hum, dropped, **defaults)


def _get(path=PATH, code=200, headers=H, params=None):
    r = _client().get(path, headers=headers, params=params)
    assert r.status_code == code, r.text
    return r


# --- shape, default window, oldest-first -------------------------------------------------------

def test_shape_default_window_and_oldest_first(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 20.0, WALL - 20.0, 24.7)
    _put("temperature_c", MONO - 10.0, WALL - 10.0, 25.1)
    _put("humidity_pct", MONO - 15.0, WALL - 15.0, 51.3)
    body = _get().json()
    assert list(body) == TOP_KEYS
    assert body["schema_version"] == 1
    assert body["source"] == "dht_stats_ring"
    assert body["window_s"] == 3600
    assert list(body["last"]) == LAST_KEYS
    assert list(body["ring"]) == RING_KEYS
    for field in ("temperature_c", "humidity_pct"):
        assert list(body[field]) == FIELD_KEYS
        samples = body[field]["samples"]
        assert body[field]["count"] == len(samples)
        ts = [row[0] for row in samples]
        assert ts == sorted(ts)
    assert body["temperature_c"]["samples"] == [
        [round(WALL - 20.0, 3), 24.7],
        [round(WALL - 10.0, 3), 25.1],
    ]
    assert body["temperature_c"]["min"] == 24.7
    assert body["temperature_c"]["max"] == 25.1
    assert body["temperature_c"]["last"] == 25.1
    assert body["humidity_pct"]["samples"] == [[round(WALL - 15.0, 3), 51.3]]
    assert body["as_of_t"] == round(WALL, 3)
    assert body["as_of"] == datetime.fromtimestamp(WALL, LISBON).isoformat(timespec="seconds")
    json.dumps(body, allow_nan=False)


def test_m2_default_window_s_3600(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 1.0, WALL - 1.0, 20.0)
    assert _get().json()["window_s"] == 3600
    spec = _client().get("/openapi.json", headers=H).json()
    params = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"]}
    assert params["window_s"]["schema"]["default"] == 3600
    assert params["window_s"]["schema"]["minimum"] == 60
    assert params["window_s"]["schema"]["maximum"] == 86400


def test_m3_m4_window_bounds_422(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 1.0, WALL - 1.0, 20.0)
    c = _client()
    assert c.get(PATH, headers=H, params={"window_s": 59}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 86401}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 60}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": 86400}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": "nope"}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": "1.5"}).status_code == 422
    assert c.get(PATH + "?window_s=", headers=H).status_code == 422


# --- window membership M5..M8, M10, M11 --------------------------------------------------------

def test_m5_left_bound_exclusive():
    body = _build(
        temperature_ring=((MONO - 3600.0, WALL - 3600.0, 11.0), (MONO - 3599.0, WALL - 3599.0, 12.0)),
        window_s=3600,
    )
    assert body["temperature_c"]["samples"] == [[round(WALL - 3599.0, 3), 12.0]]
    assert body["temperature_c"]["count"] == 1


def test_m6_now_mono_inclusive():
    body = _build(temperature_ring=((MONO, WALL, 19.5),), window_s=3600)
    assert body["temperature_c"]["samples"] == [[round(WALL, 3), 19.5]]
    assert body["last"]["temperature_c"] == 19.5


def test_m7_future_skew_excluded_from_window_and_ring():
    body = _build(
        temperature_ring=((MONO - 5.0, WALL - 5.0, 21.0), (MONO + 5.0, WALL + 5.0, 99.0)),
        window_s=3600,
    )
    assert body["temperature_c"]["samples"] == [[round(WALL - 5.0, 3), 21.0]]
    assert body["ring"]["kept_temperature_c"] == 1
    assert body["last"]["temperature_c"] == 21.0


def test_n1_future_skewed_only_ring_fails_closed_503(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO + 5.0, WALL + 5.0, 22.0)
    _put("humidity_pct", MONO + 8.0, WALL + 8.0, 40.0)
    r = _get(code=503)
    assert r.json() == {"detail": "no live dht samples yet"}
    assert dh.build_dht_history(
        tuple(mc._dht_stats.rings["temperature_c"]),
        tuple(mc._dht_stats.rings["humidity_pct"]),
        dict(mc._dht_stats._dropped_mono),
        start_mono=mc._dht_stats.start_mono,
        start_wall=mc._dht_stats.start_wall,
        cap=mc._dht_stats.cap,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=None,
        grace_s=15.0,
        tz=LISBON,
        window_s=3600,
    ) is None


def test_m8_window_uses_mono_not_wall():
    # NTP jump: wall is far outside a 60 s wall window, mono stays inside.
    body = _build(
        temperature_ring=((MONO - 10.0, WALL - 10_000.0, 18.2),),
        window_s=60,
    )
    assert body["temperature_c"]["count"] == 1
    assert body["temperature_c"]["samples"] == [[round(WALL - 10_000.0, 3), 18.2]]


def test_m10_m11_subsecond_timestamp_and_fractional_value():
    body = _build(
        temperature_ring=((MONO - 1.0, 1798023600.125, 24.7),),
        humidity_ring=((MONO - 1.0, 1798023600.125, 51.3),),
        window_s=3600,
    )
    assert body["temperature_c"]["samples"] == [[1798023600.125, 24.7]]
    assert body["humidity_pct"]["samples"] == [[1798023600.125, 51.3]]
    assert isinstance(body["temperature_c"]["samples"][0][0], float)
    assert body["temperature_c"]["last"] == 24.7
    assert body["humidity_pct"]["last"] == 51.3


def test_m9_oldest_first_not_reversed():
    body = _build(
        temperature_ring=(
            (MONO - 30.0, WALL - 30.0, 1.0),
            (MONO - 20.0, WALL - 20.0, 2.0),
            (MONO - 10.0, WALL - 10.0, 3.0),
        ),
    )
    assert [row[1] for row in body["temperature_c"]["samples"]] == [1.0, 2.0, 3.0]


# --- 503 / Q3 / retain / expired ---------------------------------------------------------------

def test_m12_m14_empty_ring_503():
    r = _get(code=503)
    assert r.json() == {"detail": "no live dht samples yet"}


def test_m13_expired_ring_503_and_unmutated(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 86400.1, WALL - 86400.1, 17.0)
    before = list(mc._dht_stats.rings["temperature_c"])
    r = _get(code=503)
    assert r.json() == {"detail": "no live dht samples yet"}
    assert list(mc._dht_stats.rings["temperature_c"]) == before


def test_m15_q3_empty_narrow_window_is_200(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 7200.0, WALL - 7200.0, 16.4)
    _put("humidity_pct", MONO - 7200.0, WALL - 7200.0, 44.0)
    body = _get(params={"window_s": 60}).json()
    for field in ("temperature_c", "humidity_pct"):
        assert body[field] == {"count": 0, "min": None, "max": None, "last": None, "samples": []}
    assert body["last"]["temperature_c"] == 16.4
    assert body["last"]["humidity_pct"] == 44.0
    assert body["ring"]["kept_temperature_c"] == 1


def test_m20_empty_field_null_not_zero(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 5.0, WALL - 5.0, 23.3)
    body = _get().json()
    assert body["humidity_pct"]["count"] == 0
    assert body["humidity_pct"]["min"] is None
    assert body["humidity_pct"]["max"] is None
    assert body["humidity_pct"]["last"] is None
    assert body["humidity_pct"]["samples"] == []
    assert body["last"]["humidity_pct"] is None


def test_m24_retained_dht_never_counted():
    mc.inject_retain_for_tests("dht", "24.7\n51.3")
    assert list(mc._dht_stats.rings["temperature_c"]) == []
    r = _get(code=503)
    assert r.json() == {"detail": "no live dht samples yet"}


def test_m18_nonfinite_tuples_rejected():
    body = _build(
        temperature_ring=(
            (MONO - 3.0, WALL - 3.0, 20.0),
            (MONO - 2.0, WALL - 2.0, math.nan),
            (MONO - 1.0, math.inf, 21.0),
            (math.nan, WALL, 22.0),
        ),
    )
    assert body["temperature_c"]["samples"] == [[round(WALL - 3.0, 3), 20.0]]
    assert body["ring"]["kept_temperature_c"] == 1


def test_m19_min_max_last_over_window_samples_only():
    body = _build(
        temperature_ring=(
            (MONO - 4000.0, WALL - 4000.0, 1.0),
            (MONO - 10.0, WALL - 10.0, 30.0),
            (MONO - 5.0, WALL - 5.0, 20.0),
        ),
        window_s=3600,
    )
    assert body["temperature_c"]["min"] == 20.0
    assert body["temperature_c"]["max"] == 30.0
    assert body["temperature_c"]["last"] == 20.0
    assert body["last"]["temperature_c"] == 20.0
    assert body["ring"]["kept_temperature_c"] == 3


# --- complete / truncated M21 M22 --------------------------------------------------------------

def test_m21_cap_eviction_sets_truncated():
    body = _build(
        temperature_ring=((MONO - 5.0, WALL - 5.0, 20.0),),
        dropped_mono={"temperature_c": MONO - 10.0, "humidity_pct": None},
        start_mono=MONO - 10_000.0,
        window_s=3600,
    )
    assert body["truncated"] is True
    assert body["complete"] is False


def test_m22_short_uptime_complete_false():
    body = _build(
        temperature_ring=((MONO - 5.0, WALL - 5.0, 20.0),),
        start_mono=MONO - 100.0,
        window_s=3600,
    )
    assert body["covered_s"] == 100.0
    assert body["complete"] is False
    assert body["truncated"] is False


def test_complete_true_after_full_window():
    body = _build(
        temperature_ring=((MONO - 5.0, WALL - 5.0, 20.0),),
        start_mono=MONO - 4000.0,
        window_s=3600,
    )
    assert body["covered_s"] == 3600.0
    assert body["complete"] is True


# --- auth, methods, no 504, immutability -------------------------------------------------------

def test_m1_auth_precedes_422(monkeypatch):
    c = _client()
    r = c.get(PATH, params={"window_s": 0})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = c.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"}, params={"window_s": 0})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    r = c.get(PATH, headers={"Authorization": "Bearer x"}, params={"window_s": 0})
    assert r.status_code == 500
    assert r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


def test_get_only_405(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 1.0, WALL - 1.0, 20.0)
    c = _client()
    for meth in ("post", "put", "patch", "delete"):
        assert getattr(c, meth)(PATH, headers=H).status_code == 405


def test_m16_no_504_when_link_down_and_ttl_stale(monkeypatch):
    _freeze(monkeypatch)
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "1")
    mc._link_down_since = MONO - 40.0
    _put("temperature_c", MONO - 120.0, WALL - 120.0, 19.0)
    _put("humidity_pct", MONO - 120.0, WALL - 120.0, 40.0)
    r = _get()
    body = r.json()
    assert body["api_mqtt"]["link"] == "down"
    assert body["api_mqtt"]["down_for_s"] == 40.0
    latest = _client().get("/telemetry/sabretooth/dht", headers=H)
    assert latest.status_code in (503, 504)


def test_m17_read_only_does_not_mutate_rings(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 5.0, WALL - 5.0, 20.0)
    _put("humidity_pct", MONO - 5.0, WALL - 5.0, 40.0)
    before_t = list(mc._dht_stats.rings["temperature_c"])
    before_h = list(mc._dht_stats.rings["humidity_pct"])
    before_d = dict(mc._dht_stats._dropped_mono)
    _get()
    assert list(mc._dht_stats.rings["temperature_c"]) == before_t
    assert list(mc._dht_stats.rings["humidity_pct"]) == before_h
    assert dict(mc._dht_stats._dropped_mono) == before_d
    src = (ROOT / "app/dht_history.py").read_text(encoding="utf-8")
    assert "._prune(" not in src
    assert ".popleft(" not in src
    assert "stats.rings" in src
    assert "rings[field].append" not in src
    assert "rings[" in src


def test_n2_shallow_copy_under_lock_then_build_outside():
    src = (ROOT / "app/dht_history.py").read_text(encoding="utf-8")
    fn = src[src.index("async def get_dht_history_snapshot"):]
    lock_at = fn.index("async with mc._lock:")
    build_at = fn.index("return build_dht_history(")
    assert lock_at < build_at
    locked = fn[lock_at:build_at]
    unlocked_before = fn[:lock_at]
    assert "et.load_zone()" in unlocked_before
    assert "mc.link_grace_s()" in unlocked_before
    for needle in (
        'tuple(stats.rings["temperature_c"])',
        'tuple(stats.rings["humidity_pct"])',
        "dict(stats._dropped_mono)",
        "stats.start_mono",
        "stats.start_wall",
        "stats.cap",
        "mc._clock()",
        "time.time()",
        "mc.link_down_for_s()",
    ):
        assert needle in locked, needle
    assert "await " not in locked
    assert "build_dht_history(" not in locked
    tree = ast.parse(src)
    snap = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "get_dht_history_snapshot")
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1
    inner = ast.dump(withs[0])
    assert "build_dht_history" not in inner
    assert inspect.iscoroutinefunction(dh.get_dht_history_snapshot)

    async def _smoke():
        return await dh.get_dht_history_snapshot(3600)

    try:
        asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))
    except TimeoutError as exc:
        raise AssertionError("nested-lock mutant hung past 5.0 s") from exc


def test_n3_stats_parity_on_live_nonexpired_rings(monkeypatch):
    # /dht/history deliberately tightens all-expired rings to read-only 503
    # (whereas /dht/stats prunes and returns 200). Parity is asserted on live rings.
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 8.0, WALL - 8.0, 24.7)
    _put("humidity_pct", MONO - 8.0, WALL - 8.0, 51.3)
    hist = _get().json()
    stats = _client().get(STATS, headers=H).json()
    assert hist["counter"] == stats["counter"]
    assert hist["api_mqtt"] == stats["api_mqtt"]
    assert hist["last"] == stats["last"]
    assert hist["ring"] == stats["ring"]
    assert hist["temperature_c"]["last"] == stats["last"]["temperature_c"]
    assert hist["humidity_pct"]["last"] == stats["last"]["humidity_pct"]


def test_n3_expired_history_503_stats_prunes_200(monkeypatch):
    _freeze(monkeypatch)
    _put("temperature_c", MONO - 90000.0, WALL - 90000.0, 12.0)
    before = list(mc._dht_stats.rings["temperature_c"])
    hist = _client().get(PATH, headers=H)
    assert hist.status_code == 503
    assert hist.json() == {"detail": "no live dht samples yet"}
    assert list(mc._dht_stats.rings["temperature_c"]) == before
    stats = _client().get(STATS, headers=H)
    assert stats.status_code == 200
    assert stats.json()["ring"]["kept_temperature_c"] == 0


def test_tz_as_of_honors_magneto_tz_not_process_tz(monkeypatch):
    _freeze(monkeypatch)
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    et.reset_for_tests()
    _put("temperature_c", MONO - 1.0, WALL, 24.7)
    body = _get().json()
    assert body["as_of"] == datetime.fromtimestamp(WALL, LISBON).isoformat(timespec="seconds")
    assert body["as_of_t"] == round(WALL, 3)
    assert body["temperature_c"]["samples"][0][0] == round(WALL, 3)


def test_dst_as_of_lisbon_spring_forward(monkeypatch):
    # 2026-03-29 01:30 UTC is 02:30 WEST after the Lisbon spring-forward.
    wall = datetime(2026, 3, 29, 1, 30, tzinfo=ZoneInfo("UTC")).timestamp()
    _freeze(monkeypatch, wall=wall)
    _put("temperature_c", MONO - 1.0, wall, 20.0)
    body = _get().json()
    assert body["as_of"] == datetime.fromtimestamp(wall, LISBON).isoformat(timespec="seconds")
    assert body["as_of"].endswith("+01:00")


# --- OpenAPI, README, frozen pins, source hygiene ----------------------------------------------

def test_m23_openapi_version_paths_and_readme():
    assert 'version="' + api.app.version + '"' in (ROOT / "app/main.py").read_text(encoding="utf-8")
    spec = _client().get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == api.app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert main.index('@app.get("/telemetry/sabretooth/dht/stats")') < main.index(
        '@app.get("/telemetry/sabretooth/dht/history")') < main.index(
        '@app.get("/telemetry/sabretooth/dht")')
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.107 — GET /telemetry/mystique/energy/daily/cost (0.127.0)" in readme
    assert "## v1.110 — GET /telemetry/sabretooth/dht/history (0.128.0)" in readme
    assert readme.index("## v1.107") < readme.index("## v1.110")
    section = readme[readme.index("## v1.110"):]
    for need in (
        "window_s=N",
        "60..86400",
        "default `3600`",
        "dht_stats_ring",
        "no live dht samples yet",
        "66 -> 67",
        "`pyproject.toml` stays 0.11.0",
        "read-only 503",
    ):
        assert need in section, need
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_frozen_sha256_pins_and_source_guards():
    assert len(FROZEN) == 39
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    src = (ROOT / "app/dht_history.py").read_text(encoding="utf-8")
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "import os", "requests", "httpx"):
        assert bad not in src, bad
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    for rel in ("app/dht_history.py", "app/main.py", "tests/test_dht_history.py", "README.md"):
        assert b"\r" not in (ROOT / rel).read_bytes()


def test_route_does_not_call_require_link_or_fresh():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[main.index("async def sabretooth_dht_history"):main.index('\n@app.get("/telemetry/sabretooth/dht")')]
    assert "Depends(require_bearer_token)" in route
    assert "_require_link" not in route
    assert "_require_fresh" not in route
    assert 'detail="no live dht samples yet"' in route
    header = main[main.index('@app.get("/telemetry/sabretooth/dht/history")'):
                  main.index("async def sabretooth_dht(")]
    assert "window_s: int = Query(default=3600, ge=60, le=86400)" in header


# --- fake broker end to end --------------------------------------------------------------------

async def _until(pred, timeout=5.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not pred():
        if loop.time() > end:
            raise AssertionError("timeout waiting for worker")
        await asyncio.sleep(0.001)


def test_fake_broker_live_oldest_first_retain_excluded(monkeypatch):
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
            await broker.publish(TEMP, "41", retain=True, store=True)
            await broker.publish(HUM, "30", retain=True, store=True)
            await _until(lambda: mc._last_temperature_c == 41.0)
            retained_only = await dh.get_dht_history_snapshot(3600)
            await broker.publish(TEMP, "24.7")
            await broker.publish(HUM, "51.3")
            await broker.publish(TEMP, "25.1")
            await broker.publish(POWER, "130")
            await _until(lambda: mc._live_count.get(TEMP, 0) == 2 and mc._live_count.get(HUM, 0) == 1)
            live = await dh.get_dht_history_snapshot(3600)
            return broker, retained_only, live
        finally:
            stop.set()
            await broker.drop_clients()
            await asyncio.wait_for(worker, 5)
            await broker.stop()

    broker, retained_only, live = asyncio.run(run())
    assert retained_only is None
    assert live is not None
    temps = [row[1] for row in live["temperature_c"]["samples"]]
    hums = [row[1] for row in live["humidity_pct"]["samples"]]
    assert temps == [24.7, 25.1]
    assert hums == [51.3]
    ts = [row[0] for row in live["temperature_c"]["samples"]]
    assert ts == sorted(ts)
    assert broker.counts and broker.total("PUBLISH") == 0, dict(broker.counts)
    assert not any(broker.will_flags.values())
    assert set(broker.counts) == {"magneto-api"}
