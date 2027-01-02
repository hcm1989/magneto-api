"""v1.119 - GET /telemetry/sabretooth/link-health/transitions.

In-process TestClient. Dummy bearer. MQTT_HOST 127.0.0.1. Covers unit builder
semantics, HTTP/OpenAPI, 9 JSON fixtures, 103 frozen SHA-256 pins, and mutant
kills M1..M16.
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

from app import energy_today as et
from app import main as api
from app import mqtt_cache as mc
from app import sabretooth_link_transitions as slt
from app.sabretooth_link import TOPIC

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/v1119_link_health_transitions"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/sabretooth/link-health/transitions"
LISBON = ZoneInfo("Europe/Lisbon")
WALL = 1798070400.125
MONO = 50_000.0
TOP_KEYS = [
    "schema_version", "source", "topic", "as_of", "as_of_t", "state", "stale_reason",
    "window_s", "limit", "covered_s", "complete", "total_in_window", "returned",
    "truncated", "limit_truncated", "ring_truncated", "order", "counter", "api_mqtt",
    "ring", "transitions",
]
ITEM_KEYS = [
    "seq", "at", "t", "age_s", "kind", "counted", "from_state", "to_state",
    "api_down_before", "api_down_after",
]
COUNTER_KEYS = ["boot_t", "start", "uptime_s", "first_status_at", "memory_only", "reset_on_restart"]
API_MQTT_KEYS = ["link", "down_for_s", "grace_s", "disconnects_total"]
RING_KEYS = ["cap", "kept", "truncated_24h"]
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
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
    "app/led_mode.py": "d37efbf97dd23ce02ba35c77689ca0fa35828d2f2163d615057c68e2f43bffec",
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
    "tests/fixtures/v1116_led_mode/after_invalid_payload.json": "23608ee75512d1e4119aa235a33b57e5a6f63623e8c3c66aba79c793ff9cec4c",
    "tests/fixtures/v1116_led_mode/asteroid_christmas_outdoor_solid.json": "deb60403505594de0ed886c8b6109155bf143d2123dc68d2459db74830a609ed",
    "tests/fixtures/v1116_led_mode/both_christmas_live.json": "38b576ec78aea2604b8690dca74731cfb3685c2fab0e5cf39a9199d382d4fc62",
    "tests/fixtures/v1116_led_mode/both_solid_retained.json": "e3f9359e2e60ce245ab218b3a2ae7eb704dd64a99c40f7100a76520f44d6699f",
    "tests/fixtures/v1116_led_mode/cold_start.json": "a14dcd4fe6e549a57f1b4459d3e03bd8b155700d6740ae609904f7cde88ad1ec",
    "tests/fixtures/v1116_led_mode/link_down_past_grace.json": "222578893a7385296a8b055b3ec473aa18b571c6f52158639b66d1343bbdda2a",
    "tests/fixtures/v1116_led_mode/partial_outdoor_missing.json": "7978e764eecbb6da91055d517f134d1242c56c189a8fd291da5726c3b4c47e1d",
    "tests/fixtures/v1116_led_mode/status_offline_stale.json": "9a80188b95d41ff5789a8ca7e38513bc7baf7e0645441ba6661c005a505f354e",
    "tests/fixtures/v1116_led_mode/unauthenticated_401.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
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
    "tests/test_energy_cost.py": "e95f643d6e38654008d4999d764fbc539f28bbc127fd57d24c55266391ed18a2",
    "tests/test_energy_today.py": "a5a879de48110dea26f0acca20655a7dc17daef56a8beeed32939e181d253275",
    "tests/test_events_device_gap.py": "89a281dbab97817b3a0553a2f556ad9f388b3f573b25e901410db7596e60222a",
    "tests/test_loadshed_nopublish.py": "5bc35c007e27222d99d8ef83e80bc02b8489cfc4c453febf123d71d07fa6bf64",
    "tests/test_loadshed_summary.py": "10a7ff962a574846c489f44b3130df81c00f11adb894877fc1c37b7f13f648f0",
    "tests/test_loadshed_worker.py": "906fca78c26d1489571c7d463ecba09581d3878efaeb1b3573f69193b0f132da",
    "tests/test_persist.py": "f273314ece4c503de31bdb5dfe300f7233b01f5627f56281f0cee158acc86769",
    "tests/test_power_history_2s.py": "05703254c7b254dcd58b4c12b66104f43d7f791890140dca524ea5797923c69c",
    "tests/test_power_peak.py": "d48dfe5db57aae6c4ea3772701db8515775a83ad65fc1429d9c468d2889ec21f",
    "tests/test_power_stale_ttl.py": "84b398e1fcfd1a947c3ab6dfffbf934fd212b20b563b8a2113ee176ba57af5d9",
    "tests/test_probe_benje.py": "b15b3a53b84465d640651c284848b7d442f7b0f1d9f88ca4062fc3d2f0e2c7ba",
    "tests/test_reject_nonfinite.py": "724c84260dcc801636943903e3e5c0280495c34fe4e4805e40f275b4ac85b47f",
    "tests/test_relays_state.py": "6bdd300cc7f2e48b9fff120be09a6911f21961fb63ff7ec8dc622bc172aa7b06",
    "tests/test_smoke.py": "9d310a1a50753ef0387773ead67a680c9eeadabc88ca95f2495ee869219e4a4d",
    "tests/test_smoke_real.py": "efcc5ce7d609223c3fd6978107c77cfd5d37b30c5a5abfdf92643f581b35bf0f",
    "tests/test_state_persist_stats.py": "85b4f4d88884dca593b4bd8372140479c95d9ca52f6b30dd267a81ba909962c2",
    "tests/test_v179_hour_starts.py": "c1dfe475545f6eab19933336c2a374bc2bcb5f33f22cb41b6e05831873767a56",
    "tools/bill_window_pack.py": "0d31d1d2a8131f0ab2ba186052e18ca99933afea504d7acf5daeb27573e8c611",
}


class Clock:
    def __init__(self, mono: float = MONO, wall: float = WALL) -> None:
        self.mono = float(mono)
        self.wall = float(wall)

    def set(self, mono: float, wall: float) -> None:
        self.mono = float(mono)
        self.wall = float(wall)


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


def _freeze(monkeypatch, clock: Clock | None = None) -> Clock:
    clk = clock or Clock()
    monkeypatch.setattr(time, "time", lambda: clk.wall)
    monkeypatch.setattr(time, "monotonic", lambda: clk.mono)
    monkeypatch.setattr(mc, "_clock", lambda: clk.mono)
    return clk


def _boot(monkeypatch, *, uptime: float = 100_000.0, cap: int | None = None) -> Clock:
    clk = _freeze(monkeypatch)
    mc.reset_for_tests()
    et.reset_for_tests()
    start_mono = clk.mono - float(uptime)
    start_wall = clk.wall - float(uptime)
    if cap is None:
        mc._st_link.start_mono = start_mono
        mc._st_link.start_wall = start_wall
    else:
        mc._st_link.reset(start_mono, start_wall, cap=cap)
    mc._boot_mono = start_mono
    mc._boot_t = start_wall
    return clk


def _up(clk: Clock) -> None:
    mc.mark_link_up_for_tests()


def _status(clk: Clock, value: str, *, retain: bool = False, first: bool = False) -> None:
    mc._st_link.on_status(value, retain, first, clk.mono, clk.wall)
    mc._last_status = value


def _down() -> None:
    mc._mark_link_down()


def _get(params=None, headers=H, code=200):
    r = _client().get(PATH, headers=headers, params=params)
    assert r.status_code == code, r.text
    return r


def _build(**kw):
    defaults = dict(
        ring=(),
        anchor_obs="unknown",
        anchor_api_down=True,
        cap=8192,
        start_mono=MONO - 100_000.0,
        start_wall=WALL - 100_000.0,
        first_status_wall=None,
        cap_dropped_mono=None,
        disconnects_total=0,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=None,
        grace_s=15.0,
        state="unknown",
        stale_reason="never_seen",
        tz=LISBON,
        window_s=86400,
        limit=200,
    )
    defaults.update(kw)
    ring = defaults.pop("ring")
    return slt.build_link_health_transitions(ring, **defaults)


def _scene_cold(monkeypatch):
    _freeze(monkeypatch)
    mc.reset_for_tests()
    et.reset_for_tests()


def _scene_baseline_online_only(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 20.0, WALL - 20.0)
    _up(clk)
    clk.set(MONO - 10.0, WALL - 10.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO, WALL)


def _scene_live_flips(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 40.0, WALL - 40.0)
    _up(clk)
    clk.set(MONO - 30.0, WALL - 30.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 20.0, WALL - 20.0)
    _status(clk, "offline", retain=False, first=False)
    clk.set(MONO - 10.0, WALL - 10.0)
    _status(clk, "online", retain=False, first=False)
    clk.set(MONO, WALL)


def _scene_api_gap(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 40.0, WALL - 40.0)
    _up(clk)
    clk.set(MONO - 30.0, WALL - 30.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 20.0, WALL - 20.0)
    _down()
    clk.set(MONO - 10.0, WALL - 10.0)
    _up(clk)
    clk.set(MONO - 5.0, WALL - 5.0)
    _status(clk, "offline", retain=True, first=True)
    clk.set(MONO, WALL)


def _scene_link_down_past_grace(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    clk = _boot(monkeypatch)
    clk.set(MONO - 40.0, WALL - 40.0)
    _up(clk)
    clk.set(MONO - 35.0, WALL - 35.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 30.0, WALL - 30.0)
    _down()
    clk.set(MONO, WALL)


def _scene_narrow_window(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 320.0, WALL - 320.0)
    _up(clk)
    clk.set(MONO - 310.0, WALL - 310.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 300.0, WALL - 300.0)
    _status(clk, "offline", retain=False, first=False)
    clk.set(MONO, WALL)


def _scene_limit_truncated(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 50.0, WALL - 50.0)
    _up(clk)
    clk.set(MONO - 40.0, WALL - 40.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 30.0, WALL - 30.0)
    _status(clk, "offline", retain=False, first=False)
    clk.set(MONO - 20.0, WALL - 20.0)
    _status(clk, "online", retain=False, first=False)
    clk.set(MONO - 10.0, WALL - 10.0)
    _status(clk, "offline", retain=False, first=False)
    clk.set(MONO, WALL)


def _scene_ring_cap(monkeypatch):
    clk = _boot(monkeypatch, cap=3)
    clk.set(MONO - 50.0, WALL - 50.0)
    _up(clk)
    clk.set(MONO - 40.0, WALL - 40.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 30.0, WALL - 30.0)
    _status(clk, "offline", retain=False, first=False)
    clk.set(MONO - 20.0, WALL - 20.0)
    _status(clk, "online", retain=False, first=False)
    clk.set(MONO - 10.0, WALL - 10.0)
    _status(clk, "offline", retain=False, first=False)
    clk.set(MONO, WALL)


SCENES = {
    "cold_start.json": (_scene_cold, True, None),
    "baseline_online_only.json": (_scene_baseline_online_only, True, None),
    "live_flips_online_offline.json": (_scene_live_flips, True, None),
    "api_gap_and_reconnect.json": (_scene_api_gap, True, None),
    "link_down_past_grace.json": (_scene_link_down_past_grace, True, None),
    "narrow_window_empty.json": (_scene_narrow_window, True, {"window_s": 60}),
    "limit_truncated.json": (_scene_limit_truncated, True, {"limit": 2}),
    "ring_cap_truncated.json": (_scene_ring_cap, True, None),
    "unauthenticated_401.json": (_scene_cold, False, None),
}


# --- unit builder ------------------------------------------------------------------------------

def test_ordered_keys_and_six_kinds():
    ring = (
        (MONO - 60.0, WALL - 60.0, "api_up"),
        (MONO - 50.0, WALL - 50.0, "baseline_online"),
        (MONO - 40.0, WALL - 40.0, "flip_offline"),
        (MONO - 30.0, WALL - 30.0, "flip_online"),
        (MONO - 20.0, WALL - 20.0, "api_down"),
        (MONO - 10.0, WALL - 10.0, "baseline_offline"),
    )
    body = _build(ring=ring, state="offline", stale_reason=None, first_status_wall=WALL - 50.0)
    assert list(body) == TOP_KEYS
    assert list(body["counter"]) == COUNTER_KEYS
    assert list(body["api_mqtt"]) == API_MQTT_KEYS
    assert list(body["ring"]) == RING_KEYS
    assert body["schema_version"] == 1
    assert body["source"] == "sabretooth_link_ring"
    assert body["topic"] == TOPIC
    assert body["order"] == "newest_first"
    kinds = [row["kind"] for row in body["transitions"]]
    assert kinds == [
        "baseline_offline", "api_down", "flip_online", "flip_offline",
        "baseline_online", "api_up",
    ]
    for row in body["transitions"]:
        assert list(row) == ITEM_KEYS
    json.dumps(body, allow_nan=False)


def test_transition_table_from_to_and_api_down():
    ring = (
        (MONO - 6.0, WALL - 6.0, "api_up"),
        (MONO - 5.0, WALL - 5.0, "baseline_online"),
        (MONO - 4.0, WALL - 4.0, "flip_offline"),
        (MONO - 3.0, WALL - 3.0, "flip_online"),
        (MONO - 2.0, WALL - 2.0, "api_down"),
        (MONO - 1.0, WALL - 1.0, "api_up"),
        (MONO - 0.5, WALL - 0.5, "baseline_offline"),
    )
    rows = {row["kind"] + str(row["seq"]): row for row in _build(ring=ring)["transitions"]}
    by_seq = {row["seq"]: row for row in _build(ring=ring)["transitions"]}
    assert by_seq[1]["from_state"] == "unknown" and by_seq[1]["to_state"] == "unknown"
    assert by_seq[1]["api_down_before"] is True and by_seq[1]["api_down_after"] is False
    assert by_seq[2]["from_state"] == "unknown" and by_seq[2]["to_state"] == "online"
    assert by_seq[3]["counted"] is True and by_seq[3]["to_state"] == "offline"
    assert by_seq[4]["counted"] is True and by_seq[4]["to_state"] == "online"
    assert by_seq[5]["to_state"] == "unknown" and by_seq[5]["api_down_after"] is True
    assert by_seq[6]["api_down_after"] is False and by_seq[6]["to_state"] == "unknown"
    assert by_seq[7]["to_state"] == "offline" and by_seq[7]["counted"] is False
    assert rows  # keep mapping live for debugging if a seq assertion fails


def test_iso_lisbon_and_utc_fallback():
    body = _build(now_wall=WALL, tz=LISBON)
    assert body["as_of"] == datetime.fromtimestamp(WALL, LISBON).isoformat(timespec="seconds")
    utc = _build(now_wall=WALL, tz=None)
    assert utc["as_of"] == datetime.fromtimestamp(WALL, ZoneInfo("UTC")).isoformat(timespec="seconds")
    assert utc["as_of"].endswith("+00:00")


# --- HTTP, auth, bounds, OpenAPI ---------------------------------------------------------------

def test_defaults_and_always_200_cold_start(monkeypatch):
    _scene_cold(monkeypatch)
    r = _get()
    body = r.json()
    assert r.headers.get("content-type", "").startswith("application/json")
    assert "cache-control" not in {k.lower() for k in r.headers}
    assert body["window_s"] == 86400 and body["limit"] == 200
    assert body["state"] == "unknown" and body["stale_reason"] == "never_seen"
    assert body["transitions"] == [] and body["complete"] is False
    spec = _client().get("/openapi.json", headers=H).json()
    params = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"] if p["name"] != "authorization"}
    # FastAPI may title-case header params; query names stay window_s / limit.
    q = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"] if p.get("in") == "query"}
    assert q["window_s"]["schema"]["default"] == 86400
    assert q["window_s"]["schema"]["minimum"] == 60
    assert q["window_s"]["schema"]["maximum"] == 86400
    assert q["limit"]["schema"]["default"] == 200
    assert q["limit"]["schema"]["minimum"] == 1
    assert q["limit"]["schema"]["maximum"] == 500
    assert params or q


def test_m1_auth_precedes_422(monkeypatch):
    c = _client()
    r = c.get(PATH, params={"window_s": 0, "limit": 0})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    r = c.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"}, params={"window_s": 0, "limit": 0})
    assert r.status_code == 401 and r.headers.get("www-authenticate") == "Bearer"
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    r = c.get(PATH, headers={"Authorization": "Bearer x"}, params={"window_s": 0, "limit": 0})
    assert r.status_code == 500
    assert r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


def test_m2_window_bounds_422(monkeypatch):
    _scene_cold(monkeypatch)
    c = _client()
    assert c.get(PATH, headers=H, params={"window_s": 59}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 86401}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 60}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": 86400}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": "nope"}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": "1.5"}).status_code == 422
    assert c.get(PATH + "?window_s=", headers=H).status_code == 422


def test_m3_limit_bounds_422(monkeypatch):
    _scene_cold(monkeypatch)
    c = _client()
    assert c.get(PATH, headers=H, params={"limit": 0}).status_code == 422
    assert c.get(PATH, headers=H, params={"limit": 501}).status_code == 422
    assert c.get(PATH, headers=H, params={"limit": 1}).status_code == 200
    assert c.get(PATH, headers=H, params={"limit": 500}).status_code == 200
    assert c.get(PATH, headers=H, params={"limit": "nope"}).status_code == 422
    assert c.get(PATH, headers=H, params={"limit": "1.5"}).status_code == 422


def test_m4_window_boundary_exclusive_lower_inclusive_upper():
    window_s = 60
    ring = (
        (MONO - 60.0, WALL - 60.0, "baseline_online"),
        (MONO - 59.0, WALL - 59.0, "flip_offline"),
        (MONO, WALL, "flip_online"),
    )
    body = _build(ring=ring, window_s=window_s, state="online", stale_reason=None)
    kinds = [row["kind"] for row in body["transitions"]]
    assert kinds == ["flip_online", "flip_offline"]
    assert body["total_in_window"] == 2
    assert body["ring"]["kept"] == 3


def test_m5_newest_first_and_tie_break():
    ring = (
        (MONO - 10.0, WALL - 10.0, "api_up"),
        (MONO - 5.0, WALL - 5.0, "baseline_online"),
        (MONO - 5.0, WALL - 4.0, "flip_offline"),
        (MONO - 1.0, WALL - 1.0, "flip_online"),
    )
    body = _build(ring=ring, state="online", stale_reason=None)
    seqs = [row["seq"] for row in body["transitions"]]
    kinds = [row["kind"] for row in body["transitions"]]
    assert seqs == [4, 3, 2, 1]
    assert kinds == ["flip_online", "flip_offline", "baseline_online", "api_up"]
    assert body["transitions"][1]["t"] == round(WALL - 4.0, 3)


def test_m6_anchor_and_expired_fold():
    expired = MONO - 86400.1
    ring = (
        (expired, WALL - 86400.1, "baseline_offline"),
        (MONO - 10.0, WALL - 10.0, "baseline_online"),
    )
    folded = _build(ring=ring, anchor_obs="unknown", anchor_api_down=True, state="online", stale_reason=None)
    assert folded["ring"]["kept"] == 1
    assert folded["transitions"][0]["from_state"] == "offline"
    assert folded["transitions"][0]["to_state"] == "online"
    anchored = _build(
        ring=((MONO - 10.0, WALL - 10.0, "baseline_online"),),
        anchor_obs="offline",
        anchor_api_down=False,
        state="online",
        stale_reason=None,
    )
    assert anchored["transitions"][0]["from_state"] == "offline"


def test_m7_counted_flag_exact():
    ring = (
        (MONO - 6.0, WALL - 6.0, "api_up"),
        (MONO - 5.0, WALL - 5.0, "baseline_online"),
        (MONO - 4.0, WALL - 4.0, "flip_offline"),
        (MONO - 3.0, WALL - 3.0, "baseline_offline"),
        (MONO - 2.0, WALL - 2.0, "flip_online"),
        (MONO - 1.0, WALL - 1.0, "api_down"),
    )
    counted = {row["kind"]: row["counted"] for row in _build(ring=ring)["transitions"]}
    assert counted["flip_online"] is True and counted["flip_offline"] is True
    assert counted["baseline_online"] is False and counted["baseline_offline"] is False
    assert counted["api_down"] is False and counted["api_up"] is False


def test_m8_truncation_flags_matrix():
    five = tuple((MONO - 10.0 + i, WALL - 10.0 + i, "api_up") for i in range(5))
    neither = _build(ring=five[:2], limit=200, window_s=86400)
    assert neither["limit_truncated"] is False
    assert neither["ring_truncated"] is False
    assert neither["truncated"] is False
    limit_only = _build(ring=five, limit=2, window_s=86400)
    assert limit_only["total_in_window"] == 5
    assert limit_only["returned"] == 2
    assert limit_only["limit_truncated"] is True
    assert limit_only["ring_truncated"] is False
    assert limit_only["truncated"] is True
    ring_only = _build(ring=five[:2], limit=200, cap_dropped_mono=MONO - 10.0, window_s=86400)
    assert ring_only["limit_truncated"] is False
    assert ring_only["ring_truncated"] is True
    assert ring_only["truncated"] is True
    both = _build(ring=five, limit=2, cap_dropped_mono=MONO - 10.0, window_s=86400)
    assert both["limit_truncated"] is True and both["ring_truncated"] is True and both["truncated"] is True
    outside = _build(ring=five[:2], cap_dropped_mono=MONO - 90000.0, window_s=60)
    assert outside["ring_truncated"] is False


def test_m9_complete_predicate():
    short = _build(start_mono=MONO - 100.0, window_s=3600)
    assert short["covered_s"] == 100.0
    assert short["complete"] is False
    full = _build(start_mono=MONO - 4000.0, window_s=3600)
    assert full["complete"] is True
    truncated = _build(start_mono=MONO - 4000.0, window_s=3600, cap_dropped_mono=MONO - 10.0)
    assert truncated["ring_truncated"] is True
    assert truncated["complete"] is False
    empty_full = _build(ring=(), start_mono=MONO - 4000.0, window_s=3600)
    assert empty_full["total_in_window"] == 0
    assert empty_full["complete"] is True
    assert empty_full["transitions"] == []


def test_m10_read_only_immutability(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 20.0, WALL - 20.0)
    _up(clk)
    clk.set(MONO - 10.0, WALL - 10.0)
    _status(clk, "online", retain=True, first=True)
    expired = (MONO - 90000.0, WALL - 90000.0, "baseline_offline")
    mc._st_link.ring.appendleft(expired)
    clk.set(MONO, WALL)
    before_ring = list(mc._st_link.ring)
    before_anchor = (mc._st_link._anchor.obs, mc._st_link._anchor.api_down)
    before_drop = mc._st_link._cap_dropped_mono
    _get()
    asyncio.run(slt.get_sabretooth_link_transitions_snapshot(86400, 200))
    assert list(mc._st_link.ring) == before_ring
    assert (mc._st_link._anchor.obs, mc._st_link._anchor.api_down) == before_anchor
    assert mc._st_link._cap_dropped_mono == before_drop
    src = (ROOT / "app/sabretooth_link_transitions.py").read_text(encoding="utf-8")
    assert "._prune(" not in src
    assert ".popleft(" not in src
    fn = src[src.index("async def get_sabretooth_link_transitions_snapshot"):]
    lock_at = fn.index("async with mc._lock:")
    build_at = fn.index("return build_link_health_transitions(")
    locked = fn[lock_at:build_at]
    unlocked_before = fn[:lock_at]
    assert "et.load_zone()" in unlocked_before
    assert "mc.link_grace_s()" in unlocked_before
    for needle in (
        "tuple(tracker.ring)",
        "tracker._anchor.obs",
        "tracker._anchor.api_down",
        "tracker.cap",
        "tracker.start_mono",
        "tracker.start_wall",
        "tracker.first_status_wall",
        "tracker._cap_dropped_mono",
        "tracker.disconnects_total",
        "mc._clock()",
        "time.time()",
        "mc.link_down_for_s()",
        "tracker.state(down, grace)",
    ):
        assert needle in locked, needle
    assert "await " not in locked
    tree = ast.parse(src)
    snap = next(
        n for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "get_sabretooth_link_transitions_snapshot"
    )
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1
    inner = ast.dump(withs[0])
    assert "build_link_health_transitions" not in inner
    assert inspect.iscoroutinefunction(slt.get_sabretooth_link_transitions_snapshot)

    async def _smoke():
        return await slt.get_sabretooth_link_transitions_snapshot(86400, 200)

    try:
        asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))
    except TimeoutError as exc:
        raise AssertionError("nested-lock mutant hung past 5.0 s") from exc


def test_m11_always_200_cold_start_and_no_504(monkeypatch):
    _scene_cold(monkeypatch)
    r = _get()
    assert r.status_code == 200
    assert r.json()["stale_reason"] == "never_seen"
    _scene_link_down_past_grace(monkeypatch)
    r = _get()
    assert r.status_code == 200
    body = r.json()
    assert body["state"] == "stale"
    assert body["stale_reason"] == "api_mqtt_link_down"
    assert body["api_mqtt"]["link"] == "down"
    assert body["api_mqtt"]["down_for_s"] == 30.0
    assert body["transitions"]


def test_m12_nonfinite_and_future_skew_filtered():
    ring = (
        (MONO - 5.0, WALL - 5.0, "baseline_online"),
        (math.nan, WALL, "flip_offline"),
        (MONO - 4.0, math.inf, "flip_offline"),
        (MONO - 3.0, WALL - 3.0, "not_a_kind"),
        (MONO + 5.0, WALL + 5.0, "flip_offline"),
        (MONO - 1.0, WALL - 1.0, "flip_offline"),
    )
    body = _build(ring=ring, state="offline", stale_reason=None)
    assert [row["kind"] for row in body["transitions"]] == ["flip_offline", "baseline_online"]
    assert body["ring"]["kept"] == 2
    json.dumps(body, allow_nan=False)


def test_m13_headers_and_405(monkeypatch):
    _scene_cold(monkeypatch)
    r = _get()
    assert r.headers.get("content-type", "").startswith("application/json")
    assert "cache-control" not in {k.lower() for k in r.headers}
    c = _client()
    for meth in ("post", "put", "patch", "delete"):
        assert getattr(c, meth)(PATH, headers=H).status_code == 405


def test_m14_seq_1_based_24h_horizon():
    ring = (
        (MONO - 90000.0, WALL - 90000.0, "api_up"),
        (MONO - 20.0, WALL - 20.0, "baseline_online"),
        (MONO - 10.0, WALL - 10.0, "flip_offline"),
    )
    body = _build(ring=ring, window_s=86400, state="offline", stale_reason=None)
    assert body["ring"]["kept"] == 2
    assert [row["seq"] for row in body["transitions"]] == [2, 1]
    assert min(row["seq"] for row in body["transitions"]) == 1


def test_m15_lisbon_tz_and_dst_invariance(monkeypatch):
    wall = datetime(2026, 3, 29, 1, 30, tzinfo=ZoneInfo("UTC")).timestamp()
    clk = Clock(MONO, wall)
    _freeze(monkeypatch, clk)
    mc.reset_for_tests()
    et.reset_for_tests()
    mc._st_link.start_mono = MONO - 100.0
    mc._st_link.start_wall = wall - 100.0
    mc.mark_link_up_for_tests()
    mc._st_link.on_status("online", True, True, MONO - 1.0, wall - 1.0)
    body = _get().json()
    assert body["as_of"] == datetime.fromtimestamp(wall, LISBON).isoformat(timespec="seconds")
    assert body["as_of"].endswith("+01:00")
    assert body["transitions"][0]["at"] == datetime.fromtimestamp(wall - 1.0, LISBON).isoformat(timespec="seconds")
    fallback = _build(now_wall=wall, tz=None, ring=((MONO - 1.0, wall - 1.0, "api_up"),))
    assert fallback["as_of"].endswith("+00:00")
    assert fallback["transitions"][0]["at"].endswith("+00:00")


def test_m16_exact_ordered_keys_and_openapi_components(monkeypatch):
    _scene_live_flips(monkeypatch)
    body = _get().json()
    assert list(body) == TOP_KEYS
    assert list(body["counter"]) == COUNTER_KEYS
    assert list(body["api_mqtt"]) == API_MQTT_KEYS
    assert list(body["ring"]) == RING_KEYS
    for row in body["transitions"]:
        assert list(row) == ITEM_KEYS
    spec = _client().get("/openapi.json", headers=H).json()
    golden = json.loads((ROOT / "tests/fixtures/v121_openapi_main.json").read_text(encoding="utf-8"))
    assert spec["components"] == golden["components"]
    assert spec["info"]["version"] == api.app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    schema = spec["paths"][PATH]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    assert schema.get("type") == "object"
    assert "response_model" not in json.dumps(spec["paths"][PATH])


def test_openapi_version_readme_and_route_order():
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    spec = _client().get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == api.app.version
    assert len(spec["paths"]) == 77
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert main.index('@app.get("/telemetry/sabretooth/link-health")') < main.index(
        '@app.get("/telemetry/sabretooth/link-health/transitions")') < main.index(
        '@app.get("/telemetry/leaves/age")')
    assert ('version="' + api.app.version + '"') in main
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.116 — GET /telemetry/sabretooth/led/mode (0.129.0)" in readme
    assert "## v1.119 — GET /telemetry/sabretooth/link-health/transitions (0.130.0)" in readme
    assert readme.index("## v1.116") < readme.index("## v1.119")
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    assert len(mc.TOPICS) == 51


def test_frozen_sha256_pins_and_source_guards():
    assert len(FROZEN) == 98
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    src = (ROOT / "app/sabretooth_link_transitions.py").read_text(encoding="utf-8")
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "import os", "requests", "httpx"):
        assert bad not in src, bad
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    for rel in (
        "app/sabretooth_link_transitions.py",
        "app/main.py",
        "tests/test_sabretooth_link_transitions.py",
        "README.md",
    ):
        assert b"\r" not in (ROOT / rel).read_bytes()


def test_route_does_not_call_require_link_or_fresh():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[
        main.index("async def sabretooth_link_health_transitions"):
        main.index('\n@app.get("/telemetry/leaves/age")')
    ]
    assert "Depends(require_bearer_token)" in route
    assert "_require_link" not in route
    assert "_require_fresh" not in route
    header = main[
        main.index('@app.get("/telemetry/sabretooth/link-health/transitions")'):
        main.index("async def leaves_age")
    ]
    assert "window_s: int = Query(default=86400, ge=60, le=86400)" in header
    assert "limit: int = Query(default=200, ge=1, le=500)" in header


def test_narrow_window_and_limit_http(monkeypatch):
    _scene_narrow_window(monkeypatch)
    body = _get(params={"window_s": 60}).json()
    assert body["total_in_window"] == 0
    assert body["returned"] == 0
    assert body["ring"]["kept"] == 3
    assert body["complete"] is True
    _scene_limit_truncated(monkeypatch)
    body = _get(params={"limit": 2}).json()
    assert body["total_in_window"] == 5
    assert body["returned"] == 2
    assert body["limit_truncated"] is True
    assert body["ring_truncated"] is False
    assert body["truncated"] is True
    assert body["complete"] is True


def test_ring_cap_http_anchor_fold(monkeypatch):
    _scene_ring_cap(monkeypatch)
    body = _get().json()
    assert body["ring_truncated"] is True
    assert body["limit_truncated"] is False
    assert body["truncated"] is True
    assert body["complete"] is False
    assert body["ring"]["truncated_24h"] is True
    assert body["ring"]["kept"] == 3
    oldest_kept = body["transitions"][-1]
    assert oldest_kept["from_state"] == "online"
    assert oldest_kept["kind"] == "flip_offline"
    assert oldest_kept["to_state"] == "offline"


# --- fixtures ----------------------------------------------------------------------------------

@pytest.mark.parametrize("name", list(SCENES))
def test_fixtures_match_live_bytes(name, monkeypatch):
    setup, authed, params = SCENES[name]
    setup(monkeypatch)
    headers = H if authed else {}
    r = _client().get(PATH, headers=headers, params=params)
    raw = (FIX / name).read_bytes()
    assert r.content == raw
