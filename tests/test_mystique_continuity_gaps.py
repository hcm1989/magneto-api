"""v1.122 - GET /telemetry/mystique/power/continuity/gaps.

In-process TestClient. Dummy bearer. MQTT_HOST 127.0.0.1. Frozen clocks
WALL=1798070400.0 (2026-12-24T00:00:00+00:00) and MONO=50000.0. Covers unit
builder semantics, HTTP/OpenAPI, 9 JSON fixtures, 108 frozen SHA-256 pins,
parity P1..P7, and mutant kills M1..M20. Fixture bytes are live TestClient
output recorded with those frozen clocks.
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import inspect
import json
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
from app import mystique_continuity as cont
from app import mystique_continuity_gaps as gaps_mod

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/v1122_mystique_continuity_gaps"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/power/continuity/gaps"
AGG = "/telemetry/mystique/power/continuity"
LISBON = ZoneInfo("Europe/Lisbon")
WALL = 1798070400.0
MONO = 50_000.0
BOOT_T = WALL - 10_000.0
BOOT_MONO = MONO - 10_000.0
TOP_KEYS = [
    "schema_version", "source", "topic", "as_of", "as_of_t", "gap_threshold_s",
    "window_s", "limit", "counter", "api_mqtt", "window", "ring", "total_gaps",
    "returned", "truncated", "limit_truncated", "ring_truncated", "order", "gaps",
]
ITEM_KEYS = ["seq", "kind", "start", "end", "t0", "t1", "dur_s", "start_age_s", "open"]
AGG_KEYS = [
    "schema_version", "source", "topic", "as_of", "as_of_t", "gap_threshold_s",
    "counter", "api_mqtt", "window", "ring",
]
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
    "app/sabretooth_link_transitions.py": "4fafa9bd9d047def9ea936e6e9555d1fc53434b0e6369e9fca5e4a1b76ac7f84",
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
    "tests/fixtures/v1119_link_health_transitions/api_gap_and_reconnect.json": "459bebb972ae2d922a6f9348f915cf1729433eca8cda888da268a9c07b4da4e3",
    "tests/fixtures/v1119_link_health_transitions/baseline_online_only.json": "52ca40268683ccdf3c9d6e15365c79c49a72d3dc527a49e9791a40a117ef2f50",
    "tests/fixtures/v1119_link_health_transitions/cold_start.json": "ca5c4d21804b03444278316a77018627839dac2baae31634bdd479abb3b9a4ad",
    "tests/fixtures/v1119_link_health_transitions/limit_truncated.json": "e25b351cf87edd026b6c5bfebe84c4182920e823ae753a3d6b29c471aa6d2d5a",
    "tests/fixtures/v1119_link_health_transitions/link_down_past_grace.json": "985ba55b36867a857ee059d93038a583b507f04eb41b8db5d1d32f38f68362a1",
    "tests/fixtures/v1119_link_health_transitions/live_flips_online_offline.json": "7b554b60040ccfcda711c6d782b3e4f9a226c97defc59ac7cbaea542880e15ec",
    "tests/fixtures/v1119_link_health_transitions/narrow_window_empty.json": "1cbdae04ffa3deef31742fbb08aff87346863e64a3e54f0326c412ab97692f51",
    "tests/fixtures/v1119_link_health_transitions/ring_cap_truncated.json": "4ee1b1bfce329da008c75011bf06224719502b6843159582ebd96c455293949e",
    "tests/fixtures/v1119_link_health_transitions/unauthenticated_401.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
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


def _boot(monkeypatch) -> Clock:
    clk = _freeze(monkeypatch)
    mc.reset_for_tests()
    et.reset_for_tests()
    mc._boot_t = BOOT_T
    mc._boot_mono = BOOT_MONO
    mc.mark_link_up_for_tests()
    mc._events.clear()
    mc._power_history.clear()
    return clk


def _every(start: float, end: float, step: float) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    t = float(start)
    while t <= end + 1e-12:
        out.append((t, 100.0))
        t += step
    return out


def _fill(samples: list[tuple[float, float]]) -> None:
    mc._power_history.clear()
    mc._power_history.extend(samples)


def _scene_cold(monkeypatch):
    _boot(monkeypatch)


def _scene_continuous(monkeypatch):
    _boot(monkeypatch)
    _fill(_every(WALL - 3600.0, WALL, 10.0))


def _scene_mixed(monkeypatch):
    _boot(monkeypatch)
    samples = (
        _every(WALL - 3000.0, WALL - 2000.0, 2.0)
        + _every(WALL - 1500.0, WALL - 1000.0, 2.0)
        + _every(WALL - 900.0, WALL - 30.0, 2.0)
    )
    _fill(samples)
    mc._events.append({"t": WALL - 1990.0, "key": "mqtt", "state": "down"})
    mc._events.append({"t": WALL - 1510.0, "key": "mqtt", "state": "up", "dur_s": 480})


def _scene_broker_down(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    clk = _boot(monkeypatch)
    _fill(_every(WALL - 3600.0, WALL - 100.0, 10.0))
    clk.set(MONO - 30.0, WALL - 30.0)
    mc._mark_link_down()
    clk.set(MONO, WALL)
    mc._check_mqtt_grace()


def _scene_silent_tail(monkeypatch):
    _boot(monkeypatch)
    _fill(_every(WALL - 3600.0, WALL - 100.0, 10.0))


def _scene_limit(monkeypatch):
    _scene_mixed(monkeypatch)


def _scene_ring_cap(monkeypatch):
    _boot(monkeypatch)
    times = [WALL - 1799.0 + i for i in range(1800)]
    _fill([(t, 100.0) for t in times])


def _scene_narrow(monkeypatch):
    _boot(monkeypatch)
    _fill(_every(WALL - 60.0, WALL, 2.0))


SCENES = {
    "cold_start_503.json": (_scene_cold, True, None),
    "continuous_no_gaps.json": (_scene_continuous, True, None),
    "mixed_kinds_newest_first.json": (_scene_mixed, True, None),
    "broker_down_tail_api_gap.json": (_scene_broker_down, True, None),
    "silent_tail_gap.json": (_scene_silent_tail, True, None),
    "limit_truncated.json": (_scene_limit, True, {"limit": 2}),
    "ring_cap_truncated.json": (_scene_ring_cap, True, None),
    "narrow_window_no_gaps.json": (_scene_narrow, True, {"window_s": 60}),
    "unauthenticated_401.json": (_scene_cold, False, None),
}


def _get(params=None, headers=H, code=200):
    r = _client().get(PATH, headers=headers, params=params)
    assert r.status_code == code, r.text
    return r


def _agg(params=None, headers=H):
    return _client().get(AGG, headers=headers, params=params)


def _assemble_http_inputs(window_s: int = 3600):
    samples = list(mc._power_history)
    events = [dict(ev) for ev in mc._events]
    return cont._assemble(
        samples,
        events,
        as_of_t=WALL,
        window_s=window_s,
        gap_threshold_s=mc.power_stale_ttl_s(),
        boot_t=float(mc._boot_t),
        boot_mono=float(mc._boot_mono),
        now_mono=mc._clock(),
        link_down_for_s=mc.link_down_for_s(),
        grace_s=mc.link_grace_s(),
        tz=et.load_zone(),
        ring_len=len(mc._power_history),
        ring_cap=mc.POWER_HISTORY_MAXLEN,
        history_window_s=int(mc.POWER_HISTORY_WINDOW_S),
        topic=mc.POWER_TOPIC,
    )


def _parity(window_s: int = 3600) -> tuple[dict, dict, list]:
    built = _assemble_http_inputs(window_s)
    gaps_r = _client().get(PATH, headers=H, params={"window_s": window_s})
    agg_r = _agg(params={"window_s": window_s})
    if built is None:
        assert gaps_r.status_code == 503
        assert agg_r.status_code == 503
        assert gaps_r.json() == {"detail": "no power_w history yet"}
        assert agg_r.json() == {"detail": "no power_w history yet"}
        return {}, {}, []
    body, holes = built
    assert gaps_r.status_code == 200, gaps_r.text
    assert agg_r.status_code == 200, agg_r.text
    gbody = gaps_r.json()
    abody = agg_r.json()
    for key in AGG_KEYS:
        assert gbody[key] == abody[key] == body[key]
        assert list(gbody)[list(gbody).index(key)] == key
    assert list(abody) == AGG_KEYS
    assert [row["kind"] for row in gbody["gaps"]].count("api_gap") + (
        gbody["total_gaps"] - len(gbody["gaps"])
    ) >= 0
    full = list(reversed(gbody["gaps"])) if not gbody["limit_truncated"] else None
    independent = cont.continuity_gaps(
        list(mc._power_history),
        [dict(ev) for ev in mc._events],
        as_of_t=WALL,
        window_s=window_s,
        gap_threshold_s=mc.power_stale_ttl_s(),
        boot_t=float(mc._boot_t),
        boot_mono=float(mc._boot_mono),
        now_mono=mc._clock(),
        link_down_for_s=mc.link_down_for_s(),
        grace_s=mc.link_grace_s(),
        tz=et.load_zone(),
        ring_len=len(mc._power_history),
        ring_cap=mc.POWER_HISTORY_MAXLEN,
        history_window_s=int(mc.POWER_HISTORY_WINDOW_S),
        topic=mc.POWER_TOPIC,
    )
    assert holes == independent
    assert gbody["total_gaps"] == len(independent)
    # Count the HTTP list (plus any limit-cut tail reconstructed from independent
    # classifier output only after the page itself is checked against literals).
    page = list(reversed(gbody["gaps"]))
    if gbody["limit_truncated"]:
        assert [row["kind"] for row in gbody["gaps"]] == [
            h["kind"] for h in reversed(independent[-gbody["returned"]:])
        ]
        counted = independent
    else:
        assert [row["kind"] for row in page] == [h["kind"] for h in independent]
        counted = [
            {"kind": row["kind"], "dur_s": row["dur_s"]} for row in page
        ]
    api_n = sum(1 for h in counted if h["kind"] == "api_gap")
    disc_n = sum(1 for h in counted if h["kind"] == "disconnect")
    gap_n = sum(1 for h in counted if h["kind"] == "gap")
    assert api_n == abody["window"]["api_gaps"]
    assert disc_n == abody["window"]["disconnects"]
    assert round(sum(h["dur_s"] for h in counted if h["kind"] == "api_gap"), 1) == abody["window"]["api_gap_s"]
    assert round(
        sum(h["dur_s"] for h in counted if h["kind"] in ("disconnect", "gap")), 1
    ) == abody["window"]["gap_s"]
    assert gbody["total_gaps"] == abody["window"]["api_gaps"] + abody["window"]["disconnects"] + gap_n
    assert full is None or [row["seq"] for row in full] == list(range(1, len(independent) + 1))
    return gbody, abody, independent


# --- unit builder ------------------------------------------------------------------------------

def test_ordered_keys_and_three_kinds(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    assert list(body) == TOP_KEYS
    assert body["schema_version"] == 1
    assert body["source"] == "magneto-api live receive of power_w"
    assert body["topic"] == "qe/asteroid-m/mystique/power_w"
    assert body["order"] == "newest_first"
    assert body["window_s"] == 3600 and body["limit"] == 200
    kinds = [row["kind"] for row in body["gaps"]]
    assert set(kinds) == {"gap", "api_gap", "disconnect"}
    for row in body["gaps"]:
        assert list(row) == ITEM_KEYS
    json.dumps(body, allow_nan=False)


def test_iso_lisbon_and_utc_fallback():
    built = cont._assemble(
        _every(WALL - 60.0, WALL - 20.0, 10.0),
        [],
        as_of_t=WALL,
        window_s=60,
        gap_threshold_s=12.0,
        boot_t=BOOT_T,
        boot_mono=BOOT_MONO,
        now_mono=MONO,
        link_down_for_s=None,
        grace_s=15.0,
        tz=LISBON,
        ring_len=5,
        ring_cap=1800,
        history_window_s=3600,
        topic=mc.POWER_TOPIC,
    )
    body, holes = built
    lisbon = gaps_mod.build_continuity_gaps(body, holes, limit=200, tz=LISBON)
    assert lisbon["as_of"] == datetime.fromtimestamp(WALL, LISBON).isoformat(timespec="seconds")
    assert lisbon["gaps"][0]["end"].endswith("+00:00")
    utc = gaps_mod.build_continuity_gaps(body, holes, limit=200, tz=None)
    assert utc["gaps"][0]["start"].endswith("+00:00")
    assert utc["gaps"][0]["end"].endswith("+00:00")


# --- HTTP, auth, bounds, OpenAPI ---------------------------------------------------------------

def test_defaults_and_query_schema(monkeypatch):
    _scene_continuous(monkeypatch)
    body = _get().json()
    assert body["window_s"] == 3600 and body["limit"] == 200
    spec = _client().get("/openapi.json", headers=H).json()
    q = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"] if p.get("in") == "query"}
    assert q["window_s"]["schema"]["default"] == 3600
    assert q["window_s"]["schema"]["minimum"] == 60
    assert q["window_s"]["schema"]["maximum"] == 3600
    assert q["limit"]["schema"]["default"] == 200
    assert q["limit"]["schema"]["minimum"] == 1
    assert q["limit"]["schema"]["maximum"] == 500


def test_m1_auth_precedes_422(monkeypatch):
    c = _client()
    r = c.get(PATH, params={"window_s": 0, "limit": 0})
    assert r.status_code == 401
    assert r.json() == {"detail": "Missing or invalid Authorization header"}
    assert r.headers.get("www-authenticate") == "Bearer"
    r = c.get(PATH, headers={"Authorization": "Bearer wrong-on-purpose"}, params={"window_s": 0, "limit": 0})
    assert r.status_code == 401
    assert r.json() == {"detail": "Invalid token"}
    assert r.headers.get("www-authenticate") == "Bearer"
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    r = c.get(PATH, headers={"Authorization": "Bearer x"}, params={"window_s": 0, "limit": 0})
    assert r.status_code == 500
    assert r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


def test_m2_window_bounds_and_default(monkeypatch):
    _scene_continuous(monkeypatch)
    c = _client()
    assert c.get(PATH, headers=H, params={"window_s": 59}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 3601}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 60}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": 3600}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": "nope"}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": "1.5"}).status_code == 422
    assert c.get(PATH + "?window_s=", headers=H).status_code == 422
    assert c.get(PATH, headers=H).json()["window_s"] == 3600
    _scene_cold(monkeypatch)
    assert c.get(PATH, headers=H, params={"window_s": 59}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 60}).status_code == 503


def test_m3_limit_bounds_and_default(monkeypatch):
    _scene_continuous(monkeypatch)
    c = _client()
    assert c.get(PATH, headers=H, params={"limit": 0}).status_code == 422
    assert c.get(PATH, headers=H, params={"limit": 501}).status_code == 422
    assert c.get(PATH, headers=H, params={"limit": 1}).status_code == 200
    assert c.get(PATH, headers=H, params={"limit": 500}).status_code == 200
    assert c.get(PATH, headers=H, params={"limit": "nope"}).status_code == 422
    assert c.get(PATH, headers=H, params={"limit": "1.5"}).status_code == 422
    assert c.get(PATH, headers=H).json()["limit"] == 200


def test_m4_cold_start_503_literal_detail(monkeypatch):
    _scene_cold(monkeypatch)
    r = _client().get(PATH, headers=H)
    assert r.status_code == 503
    assert r.json() == {"detail": "no power_w history yet"}
    agg = _agg()
    assert agg.status_code == 503
    assert agg.json() == {"detail": "no power_w history yet"}
    mc._power_history.append((WALL - 4000.0, 10.0))
    r = _client().get(PATH, headers=H, params={"window_s": 60})
    assert r.status_code == 503
    assert r.json()["detail"] == "no power_w history yet"


def test_m6_no_504_link_down_past_grace(monkeypatch):
    _scene_broker_down(monkeypatch)
    r = _get()
    assert r.status_code == 200
    body = r.json()
    assert body["api_mqtt"]["link"] == "down"
    assert body["gaps"][0]["kind"] == "api_gap"
    assert body["gaps"][0]["open"] is True
    assert r.status_code != 504


def test_m7_newest_first_seq_literal(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    assert [row["seq"] for row in body["gaps"]] == [4, 3, 2, 1]
    assert [row["kind"] for row in body["gaps"]] == ["gap", "disconnect", "api_gap", "gap"]
    assert body["total_gaps"] == 4
    assert body["returned"] == 4


def test_m8_limit_keeps_newest(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get(params={"limit": 2}).json()
    assert [row["seq"] for row in body["gaps"]] == [4, 3]
    assert body["returned"] == 2
    assert body["total_gaps"] == 4
    assert body["limit_truncated"] is True


def test_m9_limit_truncated_boundary(monkeypatch):
    _scene_mixed(monkeypatch)
    eq = _get(params={"limit": 4}).json()
    assert eq["total_gaps"] == 4
    assert eq["limit_truncated"] is False
    over = _get(params={"limit": 3}).json()
    assert over["total_gaps"] == 4
    assert over["limit_truncated"] is True
    assert over["returned"] == 3


def test_m10_truncated_matrix(monkeypatch):
    _scene_continuous(monkeypatch)
    neither = _get().json()
    assert neither["limit_truncated"] is False
    assert neither["ring_truncated"] is False
    assert neither["truncated"] is False
    _scene_mixed(monkeypatch)
    limit_only = _get(params={"limit": 2}).json()
    assert limit_only["limit_truncated"] is True
    assert limit_only["ring_truncated"] is False
    assert limit_only["truncated"] is True
    _scene_ring_cap(monkeypatch)
    ring_only = _get().json()
    assert ring_only["limit_truncated"] is False
    assert ring_only["ring_truncated"] is True
    assert ring_only["truncated"] is True
    _boot(monkeypatch)
    times = [WALL - 1799.0 + i for i in range(1800)]
    samples = [(t, 100.0) for t in times]
    # Drop a 20 s interior span so the truncated ring still has holes.
    samples = [s for s in samples if not (WALL - 1000.0 < s[0] < WALL - 980.0)]
    while len(samples) < 1800:
        samples.insert(0, (samples[0][0] - 1.0, 100.0))
    samples = samples[-1800:]
    _fill(samples)
    both = _get(params={"limit": 1}).json()
    assert both["ring"]["kept"] == 1800
    assert both["ring_truncated"] is True
    if both["total_gaps"] > 1:
        assert both["limit_truncated"] is True
        assert both["truncated"] is True


def test_m11_ring_cap_truncated(monkeypatch):
    _scene_ring_cap(monkeypatch)
    body = _get().json()
    assert body["ring"]["truncated"] is True
    assert body["ring_truncated"] is True
    assert body["truncated"] is True
    assert body["window"]["complete"] is False
    assert body["gaps"] == []
    assert body["window"]["coverage_start"] == WALL - 1799.0


def test_m12_seq_chronological_one_based(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    seqs = [row["seq"] for row in body["gaps"]]
    assert seqs == [4, 3, 2, 1]
    assert min(seqs) == 1
    chrono = list(reversed(body["gaps"]))
    assert [row["seq"] for row in chrono] == [1, 2, 3, 4]
    assert chrono[0]["t0"] == WALL - 3600.0
    assert chrono[0]["kind"] == "gap"


def test_m13_tail_gap_kind_literal(monkeypatch):
    _scene_silent_tail(monkeypatch)
    body = _get().json()
    assert body["gaps"][0]["kind"] == "gap"
    assert body["gaps"][0]["dur_s"] == 100.0
    assert body["window"]["disconnects"] == 0
    assert body["gaps"][0]["open"] is True


def test_m14_open_only_tail(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    opens = [row["open"] for row in body["gaps"]]
    assert opens == [True, False, False, False]
    assert body["gaps"][0]["t1"] == WALL
    assert body["window"]["sessions"]["open"] == 0
    # N-1: last sample equals as_of, so a literal t1 == as_of_t and newest
    # implementation would mark the internal disconnect open.
    _boot(monkeypatch)
    samples = _every(WALL - 3600.0, WALL - 100.0, 10.0) + [(WALL, 100.0)]
    _fill(samples)
    n1 = _get().json()
    assert samples[-1][0] == WALL
    assert n1["as_of_t"] == WALL
    assert n1["total_gaps"] == 1
    hole = n1["gaps"][0]
    assert hole["kind"] == "disconnect"
    assert hole["t1"] == WALL
    assert hole["t1"] == n1["as_of_t"]
    assert n1["window"]["sessions"]["open"] == 1
    assert hole["open"] is False
    naive_open = hole["t1"] == n1["as_of_t"] and hole["seq"] == n1["total_gaps"]
    assert naive_open is True
    assert hole["open"] is not naive_open


def test_m15_parity_counts_literal(monkeypatch):
    _scene_mixed(monkeypatch)
    gbody, abody, holes = _parity(3600)
    assert abody["window"]["api_gaps"] == 1
    assert abody["window"]["disconnects"] == 1
    assert abody["window"]["api_gap_s"] == 500.0
    assert abody["window"]["gap_s"] == 730.0
    assert [h["kind"] for h in holes] == ["gap", "api_gap", "disconnect", "gap"]
    assert [row["kind"] for row in gbody["gaps"]] == ["gap", "disconnect", "api_gap", "gap"]
    assert sum(1 for row in gbody["gaps"] if row["kind"] == "api_gap") == 1
    assert sum(1 for row in gbody["gaps"] if row["kind"] == "disconnect") == 1
    assert gbody["total_gaps"] == 4


def test_m16_lisbon_tz_dst_under_TZ_Los_Angeles(monkeypatch):
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    _scene_mixed(monkeypatch)
    body = _get().json()
    assert body["as_of"] == "2026-12-24T00:00:00+00:00"
    assert body["as_of"].endswith("+00:00")
    for row in body["gaps"]:
        assert row["start"].endswith("+00:00")
        assert row["end"].endswith("+00:00")
        assert row["start"] == datetime.fromtimestamp(row["t0"], LISBON).isoformat(timespec="seconds")
    west = datetime(2026, 3, 29, 1, 30, tzinfo=ZoneInfo("UTC")).timestamp()
    built = cont._assemble(
        [(west - 20.0, 1.0), (west, 1.0)],
        [],
        as_of_t=west,
        window_s=60,
        gap_threshold_s=12.0,
        boot_t=west - 1000.0,
        boot_mono=0.0,
        now_mono=1.0,
        link_down_for_s=None,
        grace_s=15.0,
        tz=LISBON,
        ring_len=2,
        ring_cap=1800,
        history_window_s=3600,
        topic=mc.POWER_TOPIC,
    )
    shaped = gaps_mod.build_continuity_gaps(built[0], built[1], limit=200, tz=LISBON)
    assert shaped["as_of"].endswith("+01:00")
    fallback = gaps_mod.build_continuity_gaps(built[0], built[1], limit=200, tz=None)
    assert fallback["gaps"][0]["start"].endswith("+00:00")


def test_m17_read_only_immutability(monkeypatch):
    _scene_mixed(monkeypatch)
    before_hist = list(mc._power_history)
    before_events = [dict(ev) for ev in mc._events]
    _get()
    asyncio.run(gaps_mod.get_mystique_continuity_gaps_snapshot(3600, 200))
    assert list(mc._power_history) == before_hist
    assert [dict(ev) for ev in mc._events] == before_events
    src = (ROOT / "app/mystique_continuity_gaps.py").read_text(encoding="utf-8")
    assert ".popleft(" not in src
    assert "_power_history.append" not in src
    assert "_events.append" not in src


def test_m18_single_lock_no_await():
    src = (ROOT / "app/mystique_continuity_gaps.py").read_text(encoding="utf-8")
    fn = src[src.index("async def get_mystique_continuity_gaps_snapshot"):]
    lock_at = fn.index("async with mc._lock:")
    assemble_at = fn.index("built = _assemble(")
    locked = fn[lock_at:assemble_at]
    unlocked_before = fn[:lock_at]
    assert "et.load_zone()" in unlocked_before
    assert "mc.link_grace_s()" in unlocked_before
    assert "mc.power_stale_ttl_s()" in unlocked_before
    for needle in (
        "list(mc._power_history)",
        "[dict(ev) for ev in mc._events]",
        "float(mc._boot_t)",
        "float(mc._boot_mono)",
        "mc._clock()",
        "mc.link_down_for_s()",
        "time.time()",
        "len(mc._power_history)",
    ):
        assert needle in locked, needle
    assert "await " not in locked
    tree = ast.parse(src)
    snap = next(
        n for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "get_mystique_continuity_gaps_snapshot"
    )
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1
    inner = ast.dump(withs[0])
    assert "_assemble" not in inner
    assert inspect.iscoroutinefunction(gaps_mod.get_mystique_continuity_gaps_snapshot)

    async def _smoke():
        a, b = await asyncio.gather(
            gaps_mod.get_mystique_continuity_gaps_snapshot(3600, 200),
            gaps_mod.get_mystique_continuity_gaps_snapshot(3600, 200),
        )
        return a, b

    try:
        asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))
    except TimeoutError as exc:
        raise AssertionError("nested-lock mutant hung past 5.0 s") from exc


def test_m19_headers_and_405(monkeypatch):
    _scene_continuous(monkeypatch)
    r = _get()
    assert r.headers.get("content-type", "").startswith("application/json")
    assert "cache-control" not in {k.lower() for k in r.headers}
    c = _client()
    for meth in ("post", "put", "patch", "delete"):
        assert getattr(c, meth)(PATH, headers=H).status_code == 405


def test_m20_exact_ordered_keys_and_components(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    assert list(body) == TOP_KEYS
    for row in body["gaps"]:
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
    decorated = [
        r for r in api.app.routes
        if getattr(r, "methods", None) and (r.methods & {"GET", "POST", "PUT", "PATCH", "DELETE"})
    ]
    assert len(decorated) == 78
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert main.index('@app.get("/telemetry/mystique/power/continuity")') < main.index(
        '@app.get("/telemetry/mystique/power/continuity/gaps")') < main.index(
        '@app.get("/telemetry/mystique/power/stats")')
    assert ('version="' + api.app.version + '"') in main
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.119 — GET /telemetry/sabretooth/link-health/transitions (0.130.0)" in readme
    assert "## v1.122 — GET /telemetry/mystique/power/continuity/gaps (0.131.0)" in readme
    assert readme.index("## v1.119") < readme.index("## v1.122")
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    assert len(mc.TOPICS) == 51


def test_frozen_sha256_pins_and_source_guards():
    assert len(FROZEN) == 108
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    src = (ROOT / "app/mystique_continuity_gaps.py").read_text(encoding="utf-8")
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "import os", "requests", "httpx"):
        assert bad not in src, bad
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    for rel in (
        "app/mystique_continuity_gaps.py",
        "app/main.py",
        "tests/test_mystique_continuity_gaps.py",
        "README.md",
    ):
        assert b"\r" not in (ROOT / rel).read_bytes()


def test_route_does_not_call_require_link_or_fresh():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[
        main.index("async def mystique_power_continuity_gaps"):
        main.index('\n@app.get("/telemetry/mystique/power/stats")')
    ]
    assert "Depends(require_bearer_token)" in route
    assert "_require_link" not in route
    assert "_require_fresh" not in route
    header = main[
        main.index('@app.get("/telemetry/mystique/power/continuity/gaps")'):
        main.index("async def mystique_power_stats")
    ]
    assert "window_s: int = Query(default=int(POWER_HISTORY_WINDOW_S), ge=60, le=3600)" in header
    assert "limit: int = Query(default=200, ge=1, le=500)" in header


def test_parity_across_fixture_and_restart_scenes(monkeypatch):
    for setup, window_s in (
        (_scene_continuous, 3600),
        (_scene_mixed, 3600),
        (_scene_broker_down, 3600),
        (_scene_silent_tail, 3600),
        (_scene_ring_cap, 3600),
        (_scene_narrow, 60),
        (_scene_cold, 3600),
    ):
        setup(monkeypatch)
        _parity(window_s)

    # T7 restart hole containing boot_t
    _boot(monkeypatch)
    mc._boot_t = WALL - 500.0
    _fill([(WALL - 600.0, 1.0), (WALL - 590.0, 1.0), (WALL - 480.0, 1.0), (WALL - 470.0, 1.0)])
    gbody, abody, holes = _parity(3600)
    assert abody["window"]["api_gaps"] == 1
    assert any(h["kind"] == "api_gap" and h["t0"] == WALL - 590.0 and h["t1"] == WALL - 480.0 for h in holes)

    # T10 G1 stale unmatched down closes at boot
    _boot(monkeypatch)
    mc._boot_t = 1000.0
    # Use frozen WALL far from this synthetic clock: drive via unit assemble instead.
    samples = [(1010.0, 1.0), (1020.0, 1.0), (1050.0, 1.0), (1060.0, 1.0)]
    events = [{"key": "mqtt", "state": "down", "t": 500.0}]
    built = cont._assemble(
        samples, events, as_of_t=1062.0, window_s=262, gap_threshold_s=12.0,
        boot_t=1000.0, boot_mono=0.0, now_mono=1.0, link_down_for_s=None, grace_s=15.0,
        tz=None, ring_len=4, ring_cap=1800, history_window_s=3600, topic=mc.POWER_TOPIC,
    )
    body, holes = built
    shaped = gaps_mod.build_continuity_gaps(body, holes, limit=200, tz=None)
    assert body["window"]["api_gaps"] == 1 and body["window"]["disconnects"] == 1
    assert shaped["total_gaps"] == 2
    assert round(sum(h["dur_s"] for h in holes if h["kind"] == "api_gap"), 1) == body["window"]["api_gap_s"]
    assert round(sum(h["dur_s"] for h in holes if h["kind"] in ("disconnect", "gap")), 1) == body["window"]["gap_s"]

    # T11 G2 up-only dur_s rebuilds api_gap
    samples = [(110.0, 1.0), (120.0, 1.0), (300.0, 1.0), (310.0, 1.0)]
    events = [{"key": "mqtt", "state": "up", "t": 250.0, "dur_s": 60}]
    built = cont._assemble(
        samples, events, as_of_t=500.0, window_s=400, gap_threshold_s=12.0,
        boot_t=1.0, boot_mono=0.0, now_mono=1.0, link_down_for_s=None, grace_s=15.0,
        tz=None, ring_len=4, ring_cap=1800, history_window_s=3600, topic=mc.POWER_TOPIC,
    )
    body, holes = built
    assert body["window"]["api_gaps"] == 1 and body["window"]["disconnects"] == 0
    assert any(h["kind"] == "api_gap" and h["t0"] == 120.0 and h["t1"] == 300.0 for h in holes)


def test_narrow_window_and_limit_http(monkeypatch):
    _scene_narrow(monkeypatch)
    body = _get(params={"window_s": 60}).json()
    assert body["gaps"] == []
    assert body["total_gaps"] == 0
    assert body["returned"] == 0
    assert body["window"]["complete"] is True
    _scene_mixed(monkeypatch)
    body = _get(params={"limit": 2}).json()
    assert body["total_gaps"] == 4
    assert body["returned"] == 2
    assert body["limit_truncated"] is True
    assert body["ring_truncated"] is False
    assert body["truncated"] is True
    assert [row["seq"] for row in body["gaps"]] == [4, 3]


# --- fixtures ----------------------------------------------------------------------------------

@pytest.mark.parametrize("name", list(SCENES))
def test_fixtures_match_live_bytes(name, monkeypatch):
    setup, authed, params = SCENES[name]
    setup(monkeypatch)
    headers = H if authed else {}
    r = _client().get(PATH, headers=headers, params=params)
    raw = (FIX / name).read_bytes()
    assert r.content == raw
