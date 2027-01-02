"""v1.125 - GET /telemetry/sabretooth/dht/continuity.

In-process TestClient. Dummy bearer. MQTT_HOST 127.0.0.1. Frozen clocks
WALL=1798070400.0 (2026-12-24T00:00:00+00:00) and MONO=50000.0. Covers unit
builder semantics, HTTP/OpenAPI, 9 JSON fixtures, 118 frozen SHA-256 pins,
/dht/history parity, Teca N-1/N-2, v1.122 N-1/N-3, and mutant kills M1..M20.
Fixture bytes are live TestClient output recorded with those frozen clocks.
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

from app import dht_history as dh
from app import energy_today as et
from app import main as api
from app import mqtt_cache as mc
from app import sabretooth_dht_continuity as cont

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/v1125_sabretooth_dht_continuity"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/sabretooth/dht/continuity"
HIST = "/telemetry/sabretooth/dht/history"
LISBON = ZoneInfo("Europe/Lisbon")
WALL = 1798070400.0
MONO = 50_000.0
BOOT_T = WALL - 10_000.0
BOOT_MONO = MONO - 10_000.0
TOP_KEYS = [
    "schema_version", "source", "topics", "as_of", "as_of_t", "gap_threshold_s",
    "window_s", "limit", "counter", "api_mqtt", "window", "ring", "order",
    "truncated", "limit_truncated", "ring_truncated", "temperature_c", "humidity_pct",
]
FIELD_KEYS = [
    "samples", "first_sample_t", "last_sample_t", "last_age_s", "open",
    "total_gaps", "returned", "api_gaps", "sensor_gaps", "gap_s", "api_gap_s",
    "max_gap_s", "truncated", "limit_truncated", "ring_truncated", "gaps",
]
ITEM_KEYS = ["seq", "kind", "start", "end", "t0", "t1", "dur_s", "start_age_s", "open"]
WINDOW_KEYS = ["window_s", "covered_s", "complete"]
RING_KEYS = ["cap", "kept_temperature_c", "kept_humidity_pct", "truncated_24h"]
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
    "app/mystique_continuity_gaps.py": "2dbab32929b1a8b4c6da3f3e72a8b0f45a700e3d169834a09f7f7cb7ccab6cff",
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
    "tests/fixtures/v1122_mystique_continuity_gaps/broker_down_tail_api_gap.json": "432500baf9fa168fb8676a3ab692b2382926483518b38d09ea7779db463b4866",
    "tests/fixtures/v1122_mystique_continuity_gaps/cold_start_503.json": "4cba9917f92928fe43aaa842d016cb9b4297c0392e27f9e479d51de5c51503df",
    "tests/fixtures/v1122_mystique_continuity_gaps/continuous_no_gaps.json": "c6e63c8edcfc895e4ec29269b1ac6aa400f9a7321ebda1b0adb28b805a9224b1",
    "tests/fixtures/v1122_mystique_continuity_gaps/limit_truncated.json": "e2a7418859c6de0723e5a9feac1ed79fd31ac430d15ebcaab8dcb1a45566ed86",
    "tests/fixtures/v1122_mystique_continuity_gaps/mixed_kinds_newest_first.json": "a239dcbf55c40a5b39113ac101096df06c64ecd62de85d27d3b9aa0e3e264490",
    "tests/fixtures/v1122_mystique_continuity_gaps/narrow_window_no_gaps.json": "2ba00bac3a91b985f794efeffa84cf0d155c0044aa244029805c6077735bd4c6",
    "tests/fixtures/v1122_mystique_continuity_gaps/ring_cap_truncated.json": "85e90d6999589fcc1f784dabcd86d4c681e3d12f60da19f24ddc1596b1eb3840",
    "tests/fixtures/v1122_mystique_continuity_gaps/silent_tail_gap.json": "37936812f955089cfc8a22cc20aed02f13972284c3d7554791273a1d28a5505d",
    "tests/fixtures/v1122_mystique_continuity_gaps/unauthenticated_401.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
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
    monkeypatch.delenv("MAGNETO_STALE_TTL_S", raising=False)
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
    mc._dht_stats.start_mono = BOOT_MONO
    mc._dht_stats.start_wall = BOOT_T
    mc.mark_link_up_for_tests()
    mc._events.clear()
    mc._dht_stats.rings["temperature_c"].clear()
    mc._dht_stats.rings["humidity_pct"].clear()
    mc._dht_stats._dropped_mono["temperature_c"] = None
    mc._dht_stats._dropped_mono["humidity_pct"] = None
    return clk


def _every(start_off: float, end_off: float, step: float = 10.0, value: float = 24.0):
    out: list[tuple[float, float, float]] = []
    t = float(start_off)
    while t <= end_off + 1e-12:
        out.append((MONO + t, WALL + t, float(value)))
        t += step
    return out


def _fill(temp, hum=None) -> None:
    hum = temp if hum is None else hum
    mc._dht_stats.rings["temperature_c"].clear()
    mc._dht_stats.rings["humidity_pct"].clear()
    mc._dht_stats.rings["temperature_c"].extend(temp)
    mc._dht_stats.rings["humidity_pct"].extend(hum)


def _scene_cold(monkeypatch):
    _boot(monkeypatch)


def _scene_continuous(monkeypatch):
    _boot(monkeypatch)
    _fill(_every(-3600.0, 0.0))


def _scene_mixed(monkeypatch, mqtt: bool = True):
    _boot(monkeypatch)
    samples = _every(-3000.0, -2000.0) + _every(-1500.0, -1000.0) + _every(-900.0, -30.0)
    _fill(samples)
    if mqtt:
        mc._events.append({"t": WALL - 1990.0, "key": "mqtt", "state": "down"})
        mc._events.append({"t": WALL - 1510.0, "key": "mqtt", "state": "up", "dur_s": 480})


def _scene_broker_down(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    clk = _boot(monkeypatch)
    _fill(_every(-3600.0, -100.0))
    clk.set(MONO - 120.0, WALL - 120.0)
    mc._mark_link_down()
    clk.set(MONO, WALL)
    mc._check_mqtt_grace()


def _scene_silent_tail(monkeypatch):
    _boot(monkeypatch)
    _fill(_every(-3600.0, -100.0))


def _scene_limit(monkeypatch):
    _scene_mixed(monkeypatch, mqtt=False)


def _scene_divergence(monkeypatch):
    _boot(monkeypatch)
    temp = _every(-3600.0, 0.0, value=24.0)
    hum = [row for row in _every(-3600.0, 0.0, value=50.0) if not (-1800.0 < (row[0] - MONO) < -1200.0)]
    _fill(temp, hum)


def _scene_window_empty(monkeypatch):
    _boot(monkeypatch)
    _fill(_every(-7200.0, -5000.0))


SCENES = {
    "cold_start_503.json": (_scene_cold, True, None),
    "continuous_no_gaps.json": (_scene_continuous, True, None),
    "mixed_kinds_newest_first.json": (_scene_mixed, True, None),
    "broker_down_tail_api_gap.json": (_scene_broker_down, True, None),
    "silent_tail_sensor_gap.json": (_scene_silent_tail, True, None),
    "limit_truncated.json": (_scene_limit, True, {"limit": 2}),
    "field_divergence_humidity_gap.json": (_scene_divergence, True, None),
    "window_without_samples_200.json": (_scene_window_empty, True, {"window_s": 3600}),
    "unauthenticated_401.json": (_scene_cold, False, None),
}


def _get(params=None, headers=H, code=200):
    r = _client().get(PATH, headers=headers, params=params)
    assert r.status_code == code, r.text
    return r


def _hist(params=None, headers=H):
    return _client().get(HIST, headers=headers, params=params)


# N-3: AST single-lock / zero-await MUST be the first test in this file.
def test_m18_single_lock_no_await():
    src = (ROOT / "app/sabretooth_dht_continuity.py").read_text(encoding="utf-8")
    fn = src[src.index("async def get_sabretooth_dht_continuity_snapshot"):]
    lock_at = fn.index("async with mc._lock:")
    build_at = fn.index("return build_dht_continuity(")
    locked = fn[lock_at:build_at]
    unlocked_before = fn[:lock_at]
    assert "et.load_zone()" in unlocked_before
    assert "mc.link_grace_s()" in unlocked_before
    assert "mc.stale_ttl_s()" in unlocked_before
    for needle in (
        'tuple(stats.rings["temperature_c"])',
        'tuple(stats.rings["humidity_pct"])',
        "dict(stats._dropped_mono)",
        "[dict(ev) for ev in mc._events]",
        "float(mc._boot_t)",
        "float(mc._boot_mono)",
        "mc._clock()",
        "time.time()",
        "mc.link_down_for_s()",
    ):
        assert needle in locked, needle
    assert "await " not in locked
    tree = ast.parse(src)
    snap = next(
        n for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "get_sabretooth_dht_continuity_snapshot"
    )
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1
    inner = withs[0]
    awaits = [n for n in ast.walk(inner) if isinstance(n, ast.Await)]
    assert awaits == []
    nested = [n for n in ast.walk(inner) if isinstance(n, ast.AsyncWith) and n is not inner]
    assert nested == []
    dumped = ast.dump(inner)
    assert "build_dht_continuity" not in dumped
    assert inspect.iscoroutinefunction(cont.get_sabretooth_dht_continuity_snapshot)

    async def _smoke():
        async def _ingest():
            async with mc._lock:
                mc._dht_stats.rings["temperature_c"].append((mc._clock(), time.time(), 20.0))

        a, _ = await asyncio.gather(
            cont.get_sabretooth_dht_continuity_snapshot(3600, 200),
            _ingest(),
        )
        return a

    try:
        asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))
    except TimeoutError as exc:
        raise AssertionError("nested-lock mutant hung past 5.0 s") from exc


def test_ordered_keys_continuous(monkeypatch):
    _scene_continuous(monkeypatch)
    body = _get().json()
    assert list(body) == TOP_KEYS
    assert list(body["window"]) == WINDOW_KEYS
    assert list(body["ring"]) == RING_KEYS
    assert body["schema_version"] == 1
    assert body["source"] == "dht_stats_ring"
    assert body["topics"] == {
        "temperature_c": "qe/asteroid-m/sabretooth/dht/temperature",
        "humidity_pct": "qe/asteroid-m/sabretooth/dht/humidity",
    }
    assert body["order"] == "newest_first"
    assert body["window_s"] == 3600 and body["limit"] == 200
    for field in ("temperature_c", "humidity_pct"):
        assert list(body[field]) == FIELD_KEYS
        assert body[field]["gaps"] == []
        assert body[field]["total_gaps"] == 0
        assert body[field]["samples"] == 360
    assert body["window"]["complete"] is True
    json.dumps(body, allow_nan=False)


def test_n1_window_complete_unrounded(monkeypatch):
    _boot(monkeypatch)
    mc._dht_stats.start_mono = MONO - (3600.0 - 0.04)
    mc._dht_stats.start_wall = WALL - (3600.0 - 0.04)
    _fill(_every(-3600.0, 0.0))
    body = _get().json()
    hist = _hist().json()
    covered = min(3600.0, 3600.0 - 0.04)
    assert covered == 3599.96
    assert body["window"]["covered_s"] == 3600.0
    assert body["window"]["covered_s"] == float(3600)
    assert body["window"]["complete"] is False
    assert hist["covered_s"] == body["window"]["covered_s"]
    assert hist["complete"] is False
    built = dh.build_dht_history(
        tuple(mc._dht_stats.rings["temperature_c"]),
        tuple(mc._dht_stats.rings["humidity_pct"]),
        dict(mc._dht_stats._dropped_mono),
        start_mono=mc._dht_stats.start_mono,
        start_wall=mc._dht_stats.start_wall,
        cap=mc._dht_stats.cap,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=None,
        grace_s=0.0,
        tz=LISBON,
        window_s=3600,
    )
    assert built["covered_s"] == 3600.0
    assert built["complete"] is False
    naive_complete = body["window"]["covered_s"] >= 3600 and not body["ring_truncated"]
    assert naive_complete is True
    assert body["window"]["complete"] is not naive_complete


def test_n2_one_decimal_gap_totals(monkeypatch):
    _boot(monkeypatch)
    samples = _every(-3600.0, -200.0) + [(MONO - 99.85, WALL - 99.85, 24.0), (MONO, WALL, 24.0)]
    _fill(samples)
    body = _get().json()
    field = body["temperature_c"]
    assert field["total_gaps"] == 2
    durs = sorted(row["dur_s"] for row in field["gaps"])
    assert durs[0] == pytest.approx(99.85)
    assert durs[1] == pytest.approx(100.15)
    assert field["gap_s"] == 200.0
    assert field["max_gap_s"] == 100.2
    assert field["max_gap_s"] != 100.15
    raw_sum = sum(row["dur_s"] for row in field["gaps"])
    assert raw_sum == pytest.approx(200.0)
    assert field["gap_s"] == round(raw_sum, 1)


def test_iso_lisbon_and_utc_fallback():
    temp = _every(-100.0, 0.0)
    body = cont.build_dht_continuity(
        tuple(temp), tuple(temp),
        {"temperature_c": None, "humidity_pct": None},
        [],
        start_mono=BOOT_MONO, start_wall=BOOT_T, cap=10800,
        now_mono=MONO, now_wall=WALL, boot_t=BOOT_T,
        link_down_for_s=None, grace_s=15.0, threshold=30.0, tz=LISBON,
        window_s=3600, limit=200,
    )
    assert body["as_of"] == datetime.fromtimestamp(WALL, LISBON).isoformat(timespec="seconds")
    utc = cont.build_dht_continuity(
        tuple(temp), tuple(temp),
        {"temperature_c": None, "humidity_pct": None},
        [],
        start_mono=BOOT_MONO, start_wall=BOOT_T, cap=10800,
        now_mono=MONO, now_wall=WALL, boot_t=BOOT_T,
        link_down_for_s=None, grace_s=15.0, threshold=30.0, tz=None,
        window_s=3600, limit=200,
    )
    assert utc["as_of"].endswith("+00:00")


def test_defaults_and_query_schema(monkeypatch):
    _scene_continuous(monkeypatch)
    body = _get().json()
    assert body["window_s"] == 3600 and body["limit"] == 200
    spec = _client().get("/openapi.json", headers=H).json()
    q = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"] if p.get("in") == "query"}
    assert q["window_s"]["schema"]["default"] == 3600
    assert q["window_s"]["schema"]["minimum"] == 60
    assert q["window_s"]["schema"]["maximum"] == 86400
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
    assert c.get(PATH, headers=H, params={"window_s": 86401}).status_code == 422
    assert c.get(PATH, headers=H, params={"window_s": 60}).status_code == 200
    assert c.get(PATH, headers=H, params={"window_s": 86400}).status_code == 200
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


def test_m4_cold_start_503_and_window_empty_200(monkeypatch):
    _scene_cold(monkeypatch)
    r = _client().get(PATH, headers=H)
    assert r.status_code == 503
    assert r.json() == {"detail": "no live dht samples yet"}
    hist = _hist()
    assert hist.status_code == 503
    assert hist.json() == {"detail": "no live dht samples yet"}
    _scene_window_empty(monkeypatch)
    r = _client().get(PATH, headers=H, params={"window_s": 3600})
    assert r.status_code == 200
    body = r.json()
    hist = _hist(params={"window_s": 3600})
    assert hist.status_code == 200
    assert hist.json()["temperature_c"]["count"] == 0
    for field in ("temperature_c", "humidity_pct"):
        assert body[field]["samples"] == 0
        assert body[field]["total_gaps"] == 1
        assert body[field]["gaps"][0]["kind"] == "sensor_gap"
        assert body[field]["gaps"][0]["open"] is True
        assert body[field]["gaps"][0]["dur_s"] == 3600.0


def test_m6_no_504_link_down_past_grace(monkeypatch):
    _scene_broker_down(monkeypatch)
    r = _get()
    assert r.status_code == 200
    body = r.json()
    assert body["api_mqtt"]["link"] == "down"
    assert body["temperature_c"]["gaps"][0]["kind"] == "api_gap"
    assert body["temperature_c"]["gaps"][0]["open"] is True
    assert r.status_code != 504


def test_m7_newest_first_seq_literal(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    for field in ("temperature_c", "humidity_pct"):
        assert [row["seq"] for row in body[field]["gaps"]] == [3, 2, 1]
        assert [row["kind"] for row in body[field]["gaps"]] == ["sensor_gap", "api_gap", "sensor_gap"]
        assert body[field]["total_gaps"] == 3
        assert body[field]["returned"] == 3


def test_m8_limit_keeps_newest(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get(params={"limit": 2}).json()
    for field in ("temperature_c", "humidity_pct"):
        assert [row["seq"] for row in body[field]["gaps"]] == [3, 2]
        assert body[field]["returned"] == 2
        assert body[field]["total_gaps"] == 3
        assert body[field]["limit_truncated"] is True


def test_m9_limit_truncated_boundary(monkeypatch):
    _scene_mixed(monkeypatch)
    eq = _get(params={"limit": 3}).json()
    assert eq["temperature_c"]["total_gaps"] == 3
    assert eq["temperature_c"]["limit_truncated"] is False
    over = _get(params={"limit": 2}).json()
    assert over["temperature_c"]["total_gaps"] == 3
    assert over["temperature_c"]["limit_truncated"] is True
    assert over["temperature_c"]["returned"] == 2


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
    _boot(monkeypatch)
    _fill(_every(-3600.0, 0.0))
    mc._dht_stats._dropped_mono["temperature_c"] = MONO - 100.0
    ring_only = _get().json()
    assert ring_only["limit_truncated"] is False
    assert ring_only["ring_truncated"] is True
    assert ring_only["truncated"] is True
    both = _get(params={"limit": 1}).json()
    _scene_mixed(monkeypatch)
    mc._dht_stats._dropped_mono["humidity_pct"] = MONO - 50.0
    both = _get(params={"limit": 1}).json()
    assert both["ring_truncated"] is True
    assert both["limit_truncated"] is True
    assert both["truncated"] is True


def test_m11_threshold_strict_and_dht_ttl(monkeypatch):
    _boot(monkeypatch)
    # spacing of exactly 30.0 s at the tail is not a gap
    samples = _every(-3600.0, 0.0)
    _fill(samples)
    body = _get().json()
    assert body["gap_threshold_s"] == 30.0
    assert body["temperature_c"]["total_gaps"] == 0
    _boot(monkeypatch)
    exact = _every(-3600.0, -30.0) + [(MONO, WALL, 24.0)]
    _fill(exact)
    thirty = _get().json()
    assert thirty["temperature_c"]["total_gaps"] == 0
    _boot(monkeypatch)
    twenty = _every(-3600.0, -20.0) + [(MONO, WALL, 24.0)]
    _fill(twenty)
    mid = _get().json()
    assert mid["gap_threshold_s"] == 30.0
    assert mid["temperature_c"]["total_gaps"] == 0
    _boot(monkeypatch)
    samples = _every(-3600.0, -60.0) + [(MONO - 29.5, WALL - 29.5, 24.0), (MONO, WALL, 24.0)]
    _fill(samples)
    tight = _get().json()
    assert tight["temperature_c"]["total_gaps"] == 1
    assert tight["temperature_c"]["gaps"][0]["dur_s"] == 30.5
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "0")
    _scene_silent_tail(monkeypatch)
    fallback = _get().json()
    assert fallback["gap_threshold_s"] == 30.0
    assert fallback["temperature_c"]["gaps"][0]["dur_s"] == 100.0
    src = (ROOT / "app/sabretooth_dht_continuity.py").read_text(encoding="utf-8")
    assert "power_stale_ttl_s" not in src
    assert "stale_ttl_s" in src


def test_m12_seq_chronological_one_based(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    seqs = [row["seq"] for row in body["temperature_c"]["gaps"]]
    assert seqs == [3, 2, 1]
    assert min(seqs) == 1
    chrono = list(reversed(body["temperature_c"]["gaps"]))
    assert [row["seq"] for row in chrono] == [1, 2, 3]
    assert chrono[0]["kind"] == "sensor_gap"
    assert chrono[0]["dur_s"] == 600.0


def test_m13_kind_literals(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    field = body["temperature_c"]
    assert [row["kind"] for row in field["gaps"]] == ["sensor_gap", "api_gap", "sensor_gap"]
    assert field["api_gaps"] == 1
    assert field["sensor_gaps"] == 2
    assert field["gap_s"] == 700.0
    assert field["api_gap_s"] == 500.0
    assert field["max_gap_s"] == 600.0
    _scene_silent_tail(monkeypatch)
    silent = _get().json()
    assert silent["temperature_c"]["gaps"][0]["kind"] == "sensor_gap"


def test_m14_open_only_tail(monkeypatch):
    _scene_mixed(monkeypatch)
    body = _get().json()
    opens = [row["open"] for row in body["temperature_c"]["gaps"]]
    assert opens == [False, False, False]
    assert body["temperature_c"]["open"] is False
    # N-1: last sample equals as_of, internal hole ending at as_of stays closed.
    _boot(monkeypatch)
    samples = _every(-3600.0, -200.0) + [(MONO, WALL, 24.0)]
    _fill(samples)
    n1 = _get().json()
    assert samples[-1][0] == MONO
    hole = n1["temperature_c"]["gaps"][0]
    assert n1["temperature_c"]["total_gaps"] == 1
    assert hole["kind"] == "sensor_gap"
    assert hole["t1"] == n1["as_of_t"]
    assert hole["open"] is False
    assert n1["temperature_c"]["open"] is False
    naive_open = hole["t1"] == n1["as_of_t"] and hole["seq"] == n1["temperature_c"]["total_gaps"]
    assert naive_open is True
    assert hole["open"] is not naive_open
    # single sample at as_of: leading hole, closed
    _boot(monkeypatch)
    _fill([(MONO, WALL, 24.0)])
    one = _get().json()
    lead = one["temperature_c"]["gaps"][0]
    assert one["temperature_c"]["total_gaps"] == 1
    assert lead["t1"] == one["as_of_t"]
    assert lead["open"] is False
    naive_lead = lead["t1"] == one["as_of_t"] and lead["seq"] == one["temperature_c"]["total_gaps"]
    assert naive_lead is True
    assert lead["open"] is not naive_lead
    _scene_silent_tail(monkeypatch)
    tail = _get().json()
    assert tail["temperature_c"]["gaps"][0]["open"] is True
    assert tail["temperature_c"]["open"] is True


def test_m15_field_divergence_literal(monkeypatch):
    _scene_divergence(monkeypatch)
    body = _get().json()
    assert body["temperature_c"]["total_gaps"] == 0
    assert body["humidity_pct"]["total_gaps"] == 1
    hole = body["humidity_pct"]["gaps"][0]
    assert hole["kind"] == "sensor_gap"
    assert hole["dur_s"] == 600.0
    raw = (FIX / "field_divergence_humidity_gap.json").read_bytes()
    assert _client().get(PATH, headers=H).content == raw


def test_m16_lisbon_tz_dst_under_TZ_Los_Angeles(monkeypatch):
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    _scene_mixed(monkeypatch)
    body = _get().json()
    assert body["as_of"] == "2026-12-24T00:00:00+00:00"
    assert body["as_of"].endswith("+00:00")
    for row in body["temperature_c"]["gaps"]:
        assert row["start"].endswith("+00:00")
        assert row["end"].endswith("+00:00")
        assert row["start"] == datetime.fromtimestamp(row["t0"], LISBON).isoformat(timespec="seconds")
    west = datetime(2026, 3, 29, 1, 30, tzinfo=ZoneInfo("UTC")).timestamp()
    temp = [(0.0, west - 20.0, 20.0), (1.0, west, 20.0)]
    built = cont.build_dht_continuity(
        tuple(temp), tuple(temp),
        {"temperature_c": None, "humidity_pct": None},
        [],
        start_mono=-1000.0, start_wall=west - 1000.0, cap=10800,
        now_mono=1.0, now_wall=west, boot_t=west - 1000.0,
        link_down_for_s=None, grace_s=15.0, threshold=12.0, tz=LISBON,
        window_s=60, limit=200,
    )
    assert built["as_of"].endswith("+01:00")
    fallback = cont.build_dht_continuity(
        tuple(temp), tuple(temp),
        {"temperature_c": None, "humidity_pct": None},
        [],
        start_mono=-1000.0, start_wall=west - 1000.0, cap=10800,
        now_mono=1.0, now_wall=west, boot_t=west - 1000.0,
        link_down_for_s=None, grace_s=15.0, threshold=12.0, tz=None,
        window_s=60, limit=200,
    )
    assert fallback["as_of"].endswith("+00:00")


def test_m17_read_only_immutability(monkeypatch):
    _scene_mixed(monkeypatch)
    mc._dht_stats.rings["temperature_c"].appendleft((MONO - 90_000.0, WALL - 90_000.0, 19.0))
    before_temp = list(mc._dht_stats.rings["temperature_c"])
    before_hum = list(mc._dht_stats.rings["humidity_pct"])
    before_drop = dict(mc._dht_stats._dropped_mono)
    before_events = [dict(ev) for ev in mc._events]
    _get()
    asyncio.run(cont.get_sabretooth_dht_continuity_snapshot(3600, 200))
    assert list(mc._dht_stats.rings["temperature_c"]) == before_temp
    assert list(mc._dht_stats.rings["humidity_pct"]) == before_hum
    assert dict(mc._dht_stats._dropped_mono) == before_drop
    assert [dict(ev) for ev in mc._events] == before_events
    src = (ROOT / "app/sabretooth_dht_continuity.py").read_text(encoding="utf-8")
    assert ".popleft(" not in src
    assert "._prune(" not in src
    assert "_events.append" not in src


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
    for field in ("temperature_c", "humidity_pct"):
        assert list(body[field]) == FIELD_KEYS
        for row in body[field]["gaps"]:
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
    assert main.index('@app.get("/telemetry/sabretooth/dht/history")') < main.index(
        '@app.get("/telemetry/sabretooth/dht/continuity")') < main.index(
        '@app.get("/telemetry/sabretooth/dht")')
    assert ('version="' + api.app.version + '"') in main
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.122 — GET /telemetry/mystique/power/continuity/gaps (0.131.0)" in readme
    assert "## v1.125 — GET /telemetry/sabretooth/dht/continuity (0.132.0)" in readme
    assert readme.index("## v1.122") < readme.index("## v1.125")
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    assert len(mc.TOPICS) == 51


def test_history_parity(monkeypatch):
    for setup, params in (
        (_scene_cold, None),
        (_scene_continuous, None),
        (_scene_mixed, None),
        (_scene_silent_tail, None),
        (_scene_window_empty, {"window_s": 3600}),
        (_scene_divergence, None),
    ):
        setup(monkeypatch)
        cont_r = _client().get(PATH, headers=H, params=params)
        hist_r = _hist(params=params)
        assert (cont_r.status_code == 503) == (hist_r.status_code == 503)
        if cont_r.status_code == 503:
            assert cont_r.json() == hist_r.json() == {"detail": "no live dht samples yet"}
            continue
        cbody = cont_r.json()
        hbody = hist_r.json()
        assert cbody["counter"] == hbody["counter"]
        assert cbody["api_mqtt"] == hbody["api_mqtt"]
        assert cbody["ring"] == hbody["ring"]
        assert cbody["window"]["covered_s"] == hbody["covered_s"]
        assert cbody["window"]["complete"] == hbody["complete"]
        window_s = 3600 if not params else params.get("window_s", 3600)
        assert cbody["temperature_c"]["samples"] == hbody["temperature_c"]["count"]
        assert cbody["humidity_pct"]["samples"] == hbody["humidity_pct"]["count"]
        assert cbody["window_s"] == window_s


def test_boot_clamped_coverage(monkeypatch):
    _boot(monkeypatch)
    mc._dht_stats.start_mono = MONO - 1200.0
    mc._dht_stats.start_wall = WALL - 1200.0
    mc._boot_mono = MONO - 1200.0
    mc._boot_t = WALL - 1200.0
    _fill(_every(-1000.0, 0.0))
    body = _get().json()
    hole = body["temperature_c"]["gaps"][0]
    assert body["temperature_c"]["total_gaps"] == 1
    assert hole["kind"] == "sensor_gap"
    assert hole["dur_s"] == 200.0
    assert hole["start"] == "2026-12-23T23:40:00+00:00"
    assert hole["end"] == "2026-12-23T23:43:20+00:00"
    assert body["window"]["covered_s"] == 1200.0
    assert body["window"]["complete"] is False


def test_frozen_sha256_pins_and_source_guards():
    assert len(FROZEN) == 118
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    src = (ROOT / "app/sabretooth_dht_continuity.py").read_text(encoding="utf-8")
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "import os", "requests", "httpx"):
        assert bad not in src, bad
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    for rel in (
        "app/sabretooth_dht_continuity.py",
        "app/main.py",
        "tests/test_sabretooth_dht_continuity.py",
        "README.md",
    ):
        assert b"\r" not in (ROOT / rel).read_bytes()


def test_route_does_not_call_require_link_or_fresh():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[
        main.index("async def sabretooth_dht_continuity"):
        main.index('\n@app.get("/telemetry/sabretooth/dht")')
    ]
    assert "Depends(require_bearer_token)" in route
    assert "_require_link" not in route
    assert "_require_fresh" not in route
    header = main[
        main.index('@app.get("/telemetry/sabretooth/dht/continuity")'):
        main.index("async def sabretooth_dht(")
    ]
    assert "window_s: int = Query(default=3600, ge=60, le=86400)" in header
    assert "limit: int = Query(default=200, ge=1, le=500)" in header


@pytest.mark.parametrize("name", list(SCENES))
def test_fixtures_match_live_bytes(name, monkeypatch):
    setup, authed, params = SCENES[name]
    setup(monkeypatch)
    headers = H if authed else {}
    r = _client().get(PATH, headers=headers, params=params)
    raw = (FIX / name).read_bytes()
    assert r.content == raw
