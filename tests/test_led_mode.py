"""v1.116 - GET /telemetry/sabretooth/led/mode.

In-process TestClient plus the real mqtt_worker fake-client path. Dummy bearer.
Covers the 15 locked cases, fixtures, and mutant kills M1..M12.
"""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import os
import time
from pathlib import Path

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from fastapi.testclient import TestClient

from app import led_mode as lm
from app import main as api
from app import mqtt_cache as mc

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/v1116_led_mode"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/sabretooth/led/mode"
STATUS = "qe/asteroid-m/sabretooth/status"
TOPIC_A = "qe/asteroid-m/sabretooth/led/asteroid-m/mode/state"
TOPIC_O = "qe/asteroid-m/sabretooth/led/outdoor/mode/state"
SWITCHBOARD = "qe/asteroid-m/sabretooth/led/switchboard/mode/state"
WALL = 1798070400.125
MONO = 50_000.0
TOP_KEYS = ["schema_version", "status", "status_link_down", "strips"]
STRIP_KEYS = ["id", "mode", "last_seen_t", "age_s", "from_retained", "stale", "rejects"]
INVALID = (
    b"Solid",
    b"CHRISTMAS",
    b" solid",
    b"christmas\n",
    b"",
    b"on",
    b"xmas",
    b"christmasxxxxxxx",
    b"\xff\xfe",
)
FROZEN = {
    ".env.example": "0fe7f0b143004c45213a12e88cff9025a8ee1bc9ed35d1e6365376f0678d8ba6",
    ".github/workflows/ci.yml": "66c2f743fa31ce04a48069e8fe2c356826dfeeaf880eccff2c9f112a04061378",
    ".gitignore": "ddd13ae5dd759140cb12f7e02bc22f7d7415e78f56b83db6486105d023528689",
    "app/__init__.py": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "app/auth.py": "d89d4dd8d24ed09b5d58960826e8ec40cd05d977d357294f9be056fbcfa5c833",
    "app/bill_check.py": "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a",
    "app/dht_history.py": "62f6162eb26a04e355794819bd8607db1ce5232d8e08696dbc17cb6f47104408",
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
    "app/mqtt_subscribe_only.py": "6212bb247e490f28c0fa33d74a4826e572654c29abece9a85f1be171fe007cdd",
    "app/mystique_continuity.py": "6c8e68b6011a5d1b6f53463e024018c830dfffe6cd1216008078dbd2fbceb0fd",
    "app/power_peak.py": "14fdaef41cfdaa09b884615d06672bb5c2349b92a22a88c8afd4f891ff15c22b",
    "app/power_stats.py": "d2c46f8a8e0cb234b4c6a80d3669a80b1c99a202286badd5bdf6563464dbc214",
    "app/relay_command.py": "c60724f823dd7a9adc7490b5c3d07982eb8815504bc647497213bd23a9f139fc",
    "app/sabretooth_link.py": "165aa8ed51da7849d529629009091638e35d9cecb8ec8502ee9ac506d20dcab1",
    "app/state_persist.py": "c711e01e5088a11778b5707693cee17c8bcd0c8a30addcc0a94db0459f55ab4e",
    "deploy/magneto-api.service": "9b4232619154bc8b05ba0be62408ecd7de1baed3f5899f61d9b7146c7522689b",
    "deploy/magneto-loadshed.example.json": "c56c7ba8eff4ff3cae79f3581b3aec15e911be98ab449a9341e6e8f288a39a45",
    "docs/sim/v161-marker-chain.sh": "c161331ec22b46d79201c6a6c24994187f8769c87e467766b974ba9ad4e085af",
    "docs/v161-prove-steps.md": "198b2abb1085b3ecccbe79f4a157cdac6bc560d1195f2d03bf1654fbe547a3df",
    "docs/v164-prove-steps.md": "5eca241625ea68f01900098ad0fd1faded28c78cbd46bf45a8df1dbd5368f3b7",
    "docs/v170-prove-steps.md": "a5a4b453e47bf8267289ca7a148c196251a881ba199ac38b7212a1585e18d0e6",
    "pyproject.toml": "48acd09eab6cac7ef7d2a6710f8beb7c39c914a9532e41421245172ad2912531",
    "pytest.ini": "b160d82f7811555051f8966d8e02750a985227c1d022208c784e606946f2eada",
    "requirements-dev.txt": "51e4ef4a504dc59794e153e9e338a87fde4c75ae03efe11cbe53fffdb52d2b97",
    "requirements.txt": "16c2a48c26633f5d858422b17d371caa4b37b6432bedc9f78588551604f934de",
    "tests/fake_broker.py": "09726a1d3ec6efda0acab98a8fbedfce417f16de46ec34c622e629c34451430d",
    "tests/fixtures/bill_window/coarse_boundary.txt": "e87257ca84a3fa9aa693b5627636248f7cc553aa1ed090ec085c62ea52c05a1e",
    "tests/fixtures/bill_window/decrease.txt": "528e8e0e52b2773ab37444b634e59c1466e21b6c8d3c73345b7348c7af3bd166",
    "tests/fixtures/bill_window/dst_window.txt": "bcaee91a7d4246fbf97d6bad38c7232b312859ae90095a1147bdc238eb083348",
    "tests/fixtures/bill_window/flat_3days.txt": "78e1dc47491355fc7e8c22cc2347118756e668e064a22155fb2381aa8291143b",
    "tests/fixtures/bill_window/late_boundary.txt": "91fa9ee51e93ff80bcec04aea9964802ce6544251118b9787dbfec5185f0dbeb",
    "tests/fixtures/bill_window/nearest_pm1.txt": "5cbb2229c2dc0960354a868772570862407965cfc7917fc915148e68bb21814d",
    "tests/fixtures/bill_window/nearest_pm2.txt": "94da31190dde614c35ed9d0f48ce7e5ac4af3e0600bcc67af449d0ef456b6170",
    "tests/fixtures/bill_window/nearest_pm3.txt": "e2bfe6fae2ea42a53f699c651bbd9a680d2725993cb9fd6f68681718c9651f83",
    "tests/fixtures/bill_window/nearest_within_tol.txt": "4bd5e734caf673f16e35fccfa736bfc62012a385a3179902cd5679e8842de2d2",
    "tests/fixtures/bill_window/s4_future.txt": "588fbd636ecaccf1f59a9859d45abd8234981a930b36eae78ff11359fa0b6245",
    "tests/fixtures/bill_window/spike_day.txt": "1db1f2ca0abeb0a7f8d43fd146536b4267ad8bc67890533d8548bac85c0f0594",
    "tests/fixtures/v106_existing_golden.json": "1be89cbc7d15aca7661ad6ac0f541deaf46fc3231bf49311986b16053bad83ba",
    "tests/fixtures/v110_existing_golden.json": "413b83504548088c0753e46a568eb1070b11b073cb3962025df446fce388e60b",
    "tests/fixtures/v110_openapi_main.json": "2dd818d3c8bffd99ad143600b568f685e862e5291b8a06f4797351c1222cc5a2",
    "tests/fixtures/v113_existing_golden.json": "92de8adaa120c3274ed8836349d54131c9d70632d16a6cd6cf54252cd505eb91",
    "tests/fixtures/v113_openapi_main.json": "a0831b9a8fc4405fa5296b2a911f1a1b0a0ce123f0657f416c2cc28c101ca9a2",
    "tests/fixtures/v119_existing_golden.json": "75b92a819a793323df46923467ce219cd0613dbedc7d6d01430e754178b71f48",
    "tests/fixtures/v119_openapi_main.json": "f394bd67cf036b3df34580892018451408739db3826733324d7a4d623285909a",
    "tests/fixtures/v121_existing_golden.json": "54400a8252ffd0fe486acc7643353850494f600b59c2cb565dba63297bef2510",
    "tests/fixtures/v121_openapi_main.json": "3677b8419dbd4e49a7f297f8d5d0df1e6b6f4da1948a30832a009b6acaf31c7f",
    "tests/fixtures/v127_relays_golden.json": "1bb808178bce286d35d85ebe3d3c53ee32c78b00dd440fc65a77be93d9b3d9a6",
    "tests/fixtures/v164_energy_months.json": "42f93f04eada4fa2345da76c8dda27c5dcf8f568b0580b7f14354b4192fc81ea",
    "tests/ls_sim.py": "17e8bbb6f45d69ee380059ece6f40176b801b8a0cd9e363f7ce64998195869c7",
    "tests/ls_traces.py": "e73abc14cb0a795ef5250cae8f7561551d71da6341015f857b045d518f0cce6f",
    "tests/test_bill_window_pack.py": "9419bf0f96bc55d2fbbd4b27f73b563ae380c19296465412498451712e7ff68e",
    "tests/test_energy_today.py": "a5a879de48110dea26f0acca20655a7dc17daef56a8beeed32939e181d253275",
    "tests/test_events_device_gap.py": "89a281dbab97817b3a0553a2f556ad9f388b3f573b25e901410db7596e60222a",
    "tests/test_loadshed_summary.py": "10a7ff962a574846c489f44b3130df81c00f11adb894877fc1c37b7f13f648f0",
    "tests/test_loadshed_worker.py": "906fca78c26d1489571c7d463ecba09581d3878efaeb1b3573f69193b0f132da",
    "tests/test_persist.py": "f273314ece4c503de31bdb5dfe300f7233b01f5627f56281f0cee158acc86769",
    "tests/test_power_history_2s.py": "05703254c7b254dcd58b4c12b66104f43d7f791890140dca524ea5797923c69c",
    "tests/test_power_peak.py": "d48dfe5db57aae6c4ea3772701db8515775a83ad65fc1429d9c468d2889ec21f",
    "tests/test_power_stale_ttl.py": "84b398e1fcfd1a947c3ab6dfffbf934fd212b20b563b8a2113ee176ba57af5d9",
    "tests/test_probe_benje.py": "b15b3a53b84465d640651c284848b7d442f7b0f1d9f88ca4062fc3d2f0e2c7ba",
    "tests/test_reject_nonfinite.py": "724c84260dcc801636943903e3e5c0280495c34fe4e4805e40f275b4ac85b47f",
    "tests/test_smoke.py": "9d310a1a50753ef0387773ead67a680c9eeadabc88ca95f2495ee869219e4a4d",
    "tests/test_smoke_real.py": "efcc5ce7d609223c3fd6978107c77cfd5d37b30c5a5abfdf92643f581b35bf0f",
    "tests/test_state_persist_stats.py": "85b4f4d88884dca593b4bd8372140479c95d9ca52f6b30dd267a81ba909962c2",
    "tests/test_v179_hour_starts.py": "c1dfe475545f6eab19933336c2a374bc2bcb5f33f22cb41b6e05831873767a56",
    "tools/bill_window_pack.py": "0d31d1d2a8131f0ab2ba186052e18ca99933afea504d7acf5daeb27573e8c611",
}


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("MQTT_PORT", "1")
    monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    mc.reset_for_tests()
    yield
    mc.reset_for_tests()


def _client():
    return TestClient(api.app)


def _freeze(monkeypatch, wall=WALL, mono=MONO):
    monkeypatch.setattr(time, "time", lambda: wall)
    monkeypatch.setattr(mc, "_clock", lambda: mono)
    monkeypatch.setattr(lm.time, "time", lambda: wall)


def _get(headers=H):
    return _client().get(PATH, headers=headers)


def _online():
    mc._last_status = "online"
    mc.mark_link_up_for_tests()


def _ingest(topic, payload, retain=False):
    lm.ingest(topic, payload, retain=retain)


class _Msg:
    def __init__(self, topic: str, payload, retain: bool = False):
        self.topic = topic
        self.payload = payload if isinstance(payload, (bytes, bytearray)) else str(payload).encode()
        self.retain = retain


def _make_client(msgs, stop):
    class FakeClient:
        def __init__(self, **kw):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def subscribe(self, *a, **k):
            pass

        @property
        def messages(self):
            async def gen():
                for m in msgs:
                    yield m
                    await asyncio.sleep(0)
                stop.set()
                yield _Msg("unrelated/topic", "x")

            return gen()

    return FakeClient


def _run_worker(monkeypatch, msgs):
    stop = asyncio.Event()
    monkeypatch.setattr(mc.aiomqtt, "Client", _make_client(msgs, stop))
    asyncio.run(asyncio.wait_for(mc.mqtt_worker(stop), 15))


def _scene_cold(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()


def _scene_both_solid_retained(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)


def _scene_asteroid_christmas_outdoor_solid(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    _online()
    _ingest(TOPIC_A, b"christmas", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)


def _scene_both_christmas_live(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    _online()
    _ingest(TOPIC_A, b"christmas", retain=False)
    _ingest(TOPIC_O, b"christmas", retain=False)


def _scene_partial_outdoor_missing(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)


def _scene_status_offline_stale(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    mc.mark_link_up_for_tests()
    mc._last_status = "offline"
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"christmas", retain=True)


def _scene_link_down_past_grace(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    _freeze(monkeypatch)
    mc.reset_for_tests()
    _online()
    _ingest(TOPIC_A, b"christmas", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)
    mc._link_down_since = MONO - 40.0


def _scene_after_invalid(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"christmas", retain=True)
    _ingest(TOPIC_A, b"Solid", retain=False)


SCENES = {
    "cold_start.json": (_scene_cold, True),
    "both_solid_retained.json": (_scene_both_solid_retained, True),
    "asteroid_christmas_outdoor_solid.json": (_scene_asteroid_christmas_outdoor_solid, True),
    "both_christmas_live.json": (_scene_both_christmas_live, True),
    "partial_outdoor_missing.json": (_scene_partial_outdoor_missing, True),
    "status_offline_stale.json": (_scene_status_offline_stale, True),
    "link_down_past_grace.json": (_scene_link_down_past_grace, True),
    "after_invalid_payload.json": (_scene_after_invalid, True),
    "unauthenticated_401.json": (_scene_cold, False),
}


# --- 15 locked cases ---------------------------------------------------------------------------

def test_01_happy_path_retained_and_live(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"christmas", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)
    body = _get().json()
    assert [s["id"] for s in body["strips"]] == ["asteroid-m", "outdoor"]
    assert body["strips"][0]["mode"] == "christmas" and body["strips"][0]["from_retained"] is True
    assert body["strips"][1]["mode"] == "solid" and body["strips"][1]["from_retained"] is True
    assert body["status"] == "online" and body["status_link_down"] is False
    assert all(s["stale"] is False for s in body["strips"])
    _ingest(TOPIC_A, b"solid", retain=False)
    live = _get().json()
    assert live["strips"][0]["mode"] == "solid" and live["strips"][0]["from_retained"] is False
    assert live["strips"][0]["stale"] is False


def test_02_cold_start(monkeypatch):
    _freeze(monkeypatch)
    r = _get()
    assert r.status_code == 200
    body = r.json()
    assert body["schema_version"] == 1
    assert body["status"] is None and body["status_link_down"] is False
    for row in body["strips"]:
        assert row["mode"] == "unknown"
        assert row["last_seen_t"] is None and row["age_s"] is None
        assert row["from_retained"] is False and row["stale"] is True and row["rejects"] == 0


def test_03_partial_strip(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    body = _get().json()
    a, o = body["strips"]
    assert a["id"] == "asteroid-m" and a["mode"] == "solid" and a["stale"] is False
    assert o["id"] == "outdoor" and o["mode"] == "unknown" and o["stale"] is True
    assert o["last_seen_t"] is None


def test_04_lwt_offline_link_down_and_reconnect(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)
    mc._last_status = "offline"
    off = _get().json()
    assert off["status"] == "offline"
    assert all(s["stale"] is True and s["mode"] == "solid" for s in off["strips"])

    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    mc._last_status = "online"
    mc._link_down_since = MONO - 40.0
    down = _get().json()
    assert down["status"] is None and down["status_link_down"] is True
    assert all(s["stale"] is True for s in down["strips"])

    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    mc.mark_link_up_for_tests()
    recon = _get().json()
    assert recon["status"] == "online"
    assert all(s["stale"] is True and s["mode"] == "solid" for s in recon["strips"])
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)
    back = _get().json()
    assert all(s["stale"] is False for s in back["strips"])


def test_05_invalid_payloads_keep_previous_and_stay_live(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"christmas", retain=False)
    _ingest(TOPIC_O, b"solid", retain=False)
    before = _get().json()
    for raw in INVALID:
        assert lm.parse_mode(raw) is None
        _ingest(TOPIC_A, raw, retain=False)
    after = _get().json()
    assert after["strips"][0]["mode"] == "christmas"
    assert after["strips"][0]["rejects"] == before["strips"][0]["rejects"] + len(INVALID)
    assert after["strips"][0]["last_seen_t"] == before["strips"][0]["last_seen_t"]
    _ingest(TOPIC_A, b"solid", retain=False)
    live = _get().json()
    assert live["strips"][0]["mode"] == "solid" and live["strips"][0]["stale"] is False


def test_06_switchboard_injection_ignored(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    before = _get().json()
    assert lm.ingest(SWITCHBOARD, b"christmas", retain=False) is False
    _run_worker(monkeypatch, [
        _Msg(STATUS, "online", retain=True),
        _Msg(TOPIC_A, b"solid", retain=True),
        _Msg(SWITCHBOARD, b"christmas", retain=False),
    ])
    after = _get().json()
    assert after["strips"][0]["mode"] == "solid"
    assert after["strips"][1]["mode"] == "unknown"
    assert before["strips"][0]["mode"] == "solid"


def test_07_auth_500_401_and_405(monkeypatch):
    c = _client()
    r = c.get(PATH)
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = c.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    for verb in (c.post, c.put, c.delete):
        assert verb(PATH, headers=H).status_code == 405
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    r = c.get(PATH, headers=H)
    assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


def test_08_json_content_type_no_cache_control(monkeypatch):
    _freeze(monkeypatch)
    r = _get()
    assert r.status_code == 200
    assert r.headers.get("content-type", "").startswith("application/json")
    assert "cache-control" not in {k.lower() for k in r.headers}


def test_09_openapi_version_paths_get_only():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = _client().get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == api.app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert main.index('@app.get("/telemetry/sabretooth/relays")') < main.index(
        '@app.get("/telemetry/sabretooth/led/mode")') < main.index(
        '@app.post("/control/sabretooth/relays/{rid}")')
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.110 — GET /telemetry/sabretooth/dht/history (0.128.0)" in readme
    assert "## v1.116 — GET /telemetry/sabretooth/led/mode (0.129.0)" in readme
    assert readme.index("## v1.110") < readme.index("## v1.116")
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_10_leaves_age_mode_rows_live_count_zero(monkeypatch):
    _run_worker(monkeypatch, [
        _Msg(STATUS, "online", retain=True),
        _Msg(TOPIC_A, b"christmas", retain=False),
        _Msg(TOPIC_O, b"solid", retain=False),
    ])
    age = _client().get("/telemetry/leaves/age", headers=H).json()
    assert len(age["leaves"]) == 51
    assert age["devices"]["sabretooth"]["leaves"] == 45
    rows = {x["topic"]: x for x in age["leaves"]}
    for topic in (TOPIC_A, TOPIC_O):
        assert rows[topic]["live_count"] == 0
        assert rows[topic]["age_s"] is None
        assert rows[topic]["device"] == "sabretooth"
    body = _get().json()
    assert body["strips"][0]["mode"] == "christmas"
    assert body["strips"][1]["mode"] == "solid"


def test_11_exact_ordered_keys_and_strip_order(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"christmas", retain=False)
    body = _get().json()
    assert list(body) == TOP_KEYS
    assert [row["id"] for row in body["strips"]] == ["asteroid-m", "outdoor"]
    for row in body["strips"]:
        assert list(row) == STRIP_KEYS


def test_12_read_only_no_publish():
    src = (ROOT / "app/led_mode.py").read_text(encoding="utf-8")
    for bad in ("aiomqtt", ".publish(", "open(", "/set", "switchboard", "+", "#"):
        assert bad not in src, bad
    cache = (ROOT / "app/mqtt_cache.py").read_text(encoding="utf-8")
    assert "bytes(message.payload)" in cache
    assert "elif topic in led_mode.BY_TOPIC:" in cache
    assert "/set" not in cache
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    assert TOPIC_A in mc.TOPICS and TOPIC_O in mc.TOPICS
    assert len(mc.TOPICS) == 51


def test_13_frozen_sha256_pins():
    assert len(FROZEN) == 84
    assert FROZEN["app/bill_check.py"] == "2818a248dc86f573ed441ba30e171c6233f754e17d90886f7ee815dc5cfb787a"
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    for rel in ("app/led_mode.py", "app/mqtt_cache.py", "app/main.py", "tests/test_led_mode.py", "README.md"):
        assert b"\r" not in (ROOT / rel).read_bytes()


def test_14_sibling_regression(monkeypatch):
    _online()
    c = _client()
    relays = c.get("/telemetry/sabretooth/relays", headers=H)
    assert relays.status_code == 200 and "relays" in relays.json()
    status = c.get("/telemetry/sabretooth/status", headers=H)
    assert status.status_code == 200 and status.json() == {"status": "online"}
    hist = c.get("/telemetry/sabretooth/dht/history", headers=H)
    assert hist.status_code == 503 and hist.json() == {"detail": "no live dht samples yet"}


def test_15_worker_raw_bytes_not_stripped(monkeypatch):
    _run_worker(monkeypatch, [
        _Msg(STATUS, "online", retain=True),
        _Msg(TOPIC_A, b"christmas\n", retain=False),
        _Msg(TOPIC_O, b" solid", retain=False),
        _Msg(TOPIC_A, b"christmas", retain=False),
    ])
    body = _get().json()
    assert body["strips"][0]["mode"] == "christmas"
    assert body["strips"][0]["rejects"] == 1
    assert body["strips"][1]["mode"] == "unknown"
    assert body["strips"][1]["rejects"] == 1


# --- fixtures ----------------------------------------------------------------------------------

@pytest.mark.parametrize("name", list(SCENES))
def test_fixtures_match_live_bytes(name, monkeypatch):
    setup, authed = SCENES[name]
    setup(monkeypatch)
    headers = H if authed else {}
    r = _client().get(PATH, headers=headers)
    raw = (FIX / name).read_bytes()
    assert r.content == raw


# --- mutant kills M1..M12 ----------------------------------------------------------------------

def test_m1_rejects_stripped_payload():
    assert lm.parse_mode(b" solid") is None
    assert lm.parse_mode(b"solid ") is None
    assert lm.parse_mode(b"christmas\n") is None


def test_m2_rejects_case_variants():
    assert lm.parse_mode(b"Solid") is None
    assert lm.parse_mode(b"CHRISTMAS") is None
    assert lm.parse_mode(b"Christmas") is None


def test_m3_strict_utf8_no_replace():
    src = inspect.getsource(lm.parse_mode)
    assert 'payload.decode("utf-8")' in src or 'raw.decode("utf-8")' in src
    assert 'errors="replace"' not in src
    assert lm.parse_mode(b"\xff\xfe") is None


def test_m4_rejects_overlong_before_decode():
    assert lm.parse_mode(b"x" * 17) is None
    assert lm.parse_mode(b"christmasxxxxxxx") is None
    src = inspect.getsource(lm.parse_mode)
    assert "len(" in src and "MAX_PAYLOAD_LEN" in src
    assert lm.MAX_PAYLOAD_LEN == 16


def test_m5_worker_uses_raw_bytes_not_stripped_raw():
    cache = (ROOT / "app/mqtt_cache.py").read_text(encoding="utf-8")
    block = cache[cache.index("elif topic in led_mode.BY_TOPIC:"):cache.index("elif topic == STATUS_TOPIC:")]
    assert "bytes(message.payload)" in block
    assert "_ingest_led_mode_locked(topic, payload" in block
    assert "led_mode.ingest(topic, raw" not in block
    helper = cache[cache.index("async def _ingest_led_mode_locked"):cache.index("def box_mode")]
    assert "led_mode.ingest(topic, payload, retain=retain)" in helper


def test_m6_invalid_does_not_overwrite_previous(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_A, b"xmas", retain=False)
    row = _get().json()["strips"][0]
    assert row["mode"] == "solid" and row["rejects"] == 1


def test_m7_stale_not_driven_by_age(monkeypatch):
    _freeze(monkeypatch, wall=WALL)
    _online()
    _ingest(TOPIC_A, b"solid", retain=True)
    _ingest(TOPIC_O, b"solid", retain=True)
    monkeypatch.setattr(time, "time", lambda: WALL + 10_000.0)
    body = _get().json()
    assert body["strips"][0]["age_s"] == 10000.0
    assert body["strips"][0]["stale"] is False


def test_m8_reconnect_resets_seen_since_connect(monkeypatch):
    _freeze(monkeypatch)
    _online()
    _ingest(TOPIC_A, b"christmas", retain=True)
    _ingest(TOPIC_O, b"christmas", retain=True)
    assert all(s["stale"] is False for s in _get().json()["strips"])
    mc.mark_link_up_for_tests()
    body = _get().json()
    assert all(s["stale"] is True and s["mode"] == "christmas" for s in body["strips"])


def test_m9_parse_accepts_only_exact_bytes():
    assert lm.parse_mode(b"solid") == "solid"
    assert lm.parse_mode(b"christmas") == "christmas"
    assert lm.parse_mode(b"") is None
    assert lm.parse_mode(b"on") is None


def test_m10_unknown_topic_ignored():
    assert lm.ingest(SWITCHBOARD, b"solid", retain=False) is False
    assert lm.copy_state()["asteroid-m"]["mode"] == "unknown"


def test_m11_snapshot_lock_has_no_await():
    src = inspect.getsource(mc.get_led_mode_snapshot)
    inside = src[src.index("async with _lock:"):src.index("past =")]
    assert "await " not in inside
    assert "led_mode.copy_state()" in src
    assert "led_mode.build_snapshot(" in src


def test_m12_live_mode_payload_does_not_stamp_live_count(monkeypatch):
    cache = (ROOT / "app/mqtt_cache.py").read_text(encoding="utf-8")
    block = cache[cache.index("elif topic in led_mode.BY_TOPIC:"):cache.index("elif topic == STATUS_TOPIC:")]
    assert "continue" in block
    _run_worker(monkeypatch, [_Msg(TOPIC_A, b"solid", retain=False)])
    age = _client().get("/telemetry/leaves/age", headers=H).json()
    row = next(x for x in age["leaves"] if x["topic"] == TOPIC_A)
    assert row["live_count"] == 0 and row["age_s"] is None
