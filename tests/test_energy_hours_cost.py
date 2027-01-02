"""v1.128 - GET /telemetry/mystique/energy/hours/cost.

In-process TestClient. Dummy bearer. MQTT_HOST 127.0.0.1. Frozen Europe/Lisbon
clocks. Covers AST single-lock / zero-await (first test), unit builder, HTTP /
OpenAPI, 9 JSON fixtures, 128 frozen SHA-256 pins, /energy/hours parity P1..P8,
and mutant kills M1..M20. Fixture bytes are live TestClient output recorded with
those frozen clocks.
"""
from __future__ import annotations

import ast
import asyncio
import copy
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
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")

from fastapi.testclient import TestClient

from app import bill_check as bc
from app import energy_hours as eh
from app import energy_hours_cost as ehc
from app import energy_today as et
from app import main as api
from app import mqtt_cache as mc

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/v1128_energy_hours_cost"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/mystique/energy/hours/cost"
HOURS = "/telemetry/mystique/energy/hours"
LISBON = ZoneInfo("Europe/Lisbon")
TOP_KEYS = ["schema_version", "tz", "as_of", "prices", "today", "yesterday"]
PRICE_KEYS = ["energy_eur_per_kwh", "power_eur_per_day", "source", "vat_included", "rounding"]
DAY_KEYS = [
    "day", "day_start", "total", "partial", "since", "hours_priced", "hours_unpriced",
    "hours_partial", "energy_eur", "lower_bound", "buckets",
]
BUCKET_KEYS = ["start", "kwh", "wh", "partial", "in_progress", "energy_eur"]
HOURS_BUCKET_KEYS = ["start", "kwh", "wh", "partial", "in_progress"]
ROUNDING = (
    "per hour, half-up to 0.01: energy_eur = wh / 1000 x price from the raw Wh; "
    "day energy_eur = sum of priced hourly energy_eur; standing charge is per day, not per hour"
)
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
    "app/sabretooth_dht_continuity.py": "87524e235a14bbb7f7472a65f7eb6e44072f2a174cad14aef660985aefb93543",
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
    "tests/fixtures/v1125_sabretooth_dht_continuity/broker_down_tail_api_gap.json": "27776a3ffa7e4cd5eb4069eaa889f66f6ed5868147072b906a6038a0a0c14589",
    "tests/fixtures/v1125_sabretooth_dht_continuity/cold_start_503.json": "365092a02590c3260e750df78cb737fae9fc9ab71f67c0cbec3feff4b25c7ad7",
    "tests/fixtures/v1125_sabretooth_dht_continuity/continuous_no_gaps.json": "853c16c7d0a6b21bbe4e1cc30c17fc8c3d69fc9120a21ba37c537e5c2421b875",
    "tests/fixtures/v1125_sabretooth_dht_continuity/field_divergence_humidity_gap.json": "8bdeed53f57e50fd4d44721e54eb902661df2ba6c26c42a16ece0f33b89de3de",
    "tests/fixtures/v1125_sabretooth_dht_continuity/limit_truncated.json": "57f821cb590bbee9cf1b8db7eb53dcb7be3d7da6d27f638a588fee12fb8e8599",
    "tests/fixtures/v1125_sabretooth_dht_continuity/mixed_kinds_newest_first.json": "cd3dc84ba1ea394943eab80fd97a4e7f9a2351f8f1bca5db62c80fc4e2a5ee74",
    "tests/fixtures/v1125_sabretooth_dht_continuity/silent_tail_sensor_gap.json": "b3db8b11dce250f56c96504d74bf078b66686b2df688e75b2257991b54b525d7",
    "tests/fixtures/v1125_sabretooth_dht_continuity/unauthenticated_401.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
    "tests/fixtures/v1125_sabretooth_dht_continuity/window_without_samples_200.json": "e36b77f76e8b5811473d08b52c59ae1fadfb184c7a36f0c19fc81159c8783ca9",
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


def _epoch(y, m, d, hh=0, mm=0, ss=0) -> float:
    return datetime(y, m, d, hh, mm, ss, tzinfo=LISBON).timestamp()


def _reset() -> None:
    mc.reset_for_tests()
    et.reset_for_tests()
    eh.reset_for_tests()
    et.set_wall_time_for_tests(None)
    os.environ["MAGNETO_LINK_GRACE_S"] = "0"
    os.environ["MAGNETO_API_TOKEN"] = TOKEN
    os.environ["MAGNETO_TZ"] = "Europe/Lisbon"
    os.environ["MAGNETO_STALE_TTL_S"] = "30"


@pytest.fixture(autouse=True)
def _auto_reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_TZ", "Europe/Lisbon")
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("MQTT_PORT", "1")
    monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
    monkeypatch.setenv("MAGNETO_STALE_TTL_S", "30")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    _reset()
    yield
    _reset()


def _client():
    return TestClient(api.app)


def _inject_at(t: float, wh: int) -> None:
    et.set_wall_time_for_tests(lambda t=t: t)
    mc.inject_live_for_tests("energy_wh", str(int(wh)))


def _prime(t0: float, base: int = 6_288_000) -> int:
    _inject_at(t0, base)
    _inject_at(t0 + 10, base + 231)
    return base + 231


def _scene_cold() -> None:
    _reset()


def _scene_unauth() -> None:
    _reset()


def _scene_retained() -> None:
    _reset()
    mc.inject_retain_for_tests("energy_wh", "1234567")


def _scene_no_hours() -> None:
    _reset()
    t = _epoch(2026, 10, 14, 2, 10, 10)
    _inject_at(t, 1_234_567)
    et.reset_for_tests()
    eh.reset_for_tests()
    et.set_wall_time_for_tests(lambda: t)


def _scene_a() -> None:
    _reset()
    meter = _prime(_epoch(2026, 10, 13, 20, 0, 0))
    meter += 250
    _inject_at(_epoch(2026, 10, 13, 20, 10, 0), meter)
    meter += 350
    _inject_at(_epoch(2026, 10, 13, 21, 10, 0), meter)
    meter += 250
    _inject_at(_epoch(2026, 10, 13, 22, 10, 0), meter)
    meter += 350
    _inject_at(_epoch(2026, 10, 13, 23, 10, 0), meter)
    _inject_at(_epoch(2026, 10, 14, 0, 0, 5), meter)
    meter += 250
    _inject_at(_epoch(2026, 10, 14, 0, 10, 0), meter)
    meter += 350
    _inject_at(_epoch(2026, 10, 14, 1, 10, 0), meter)
    meter += 50
    _inject_at(_epoch(2026, 10, 14, 2, 10, 10), meter)


def _scene_absorb() -> None:
    _reset()
    meter = _prime(_epoch(2026, 10, 13, 23, 50, 0))
    _inject_at(_epoch(2026, 10, 14, 0, 0, 3), meter)


def _scene_b() -> None:
    _reset()
    meter = _prime(_epoch(2026, 10, 12, 0, 0, 0))
    meter += 84
    _inject_at(_epoch(2026, 10, 12, 0, 20, 0), meter)
    t = _epoch(2026, 10, 12, 0, 30, 0)
    end = _epoch(2026, 10, 12, 3, 10, 0)
    while t <= end:
        _inject_at(t, meter)
        t += 600
    et.set_wall_time_for_tests(lambda: end)


def _scene_b2() -> None:
    _reset()
    meter = _prime(_epoch(2026, 10, 12, 14, 50, 0))
    _inject_at(_epoch(2026, 10, 12, 14, 59, 50), meter + 7)
    et.set_wall_time_for_tests(lambda: _epoch(2026, 10, 12, 15, 0, 2))


def _scene_row_sum() -> None:
    _reset()
    meter = _prime(_epoch(2026, 10, 14, 8, 0, 0))
    meter += 40
    _inject_at(_epoch(2026, 10, 14, 8, 10, 0), meter)
    meter += 40
    _inject_at(_epoch(2026, 10, 14, 9, 10, 0), meter)
    meter += 40
    _inject_at(_epoch(2026, 10, 14, 10, 10, 0), meter)


def _scene_dst_walk(start, end) -> None:
    _reset()
    meter = _prime(_epoch(*start))
    t = _epoch(*start) + 600
    stop = _epoch(*end)
    while t <= stop:
        meter += 1
        _inject_at(t, meter)
        t += 600
    et.set_wall_time_for_tests(lambda: stop)


def _scene_dst_fall() -> None:
    _scene_dst_walk((2026, 10, 25, 0, 0, 0), (2026, 10, 26, 12, 0, 0))


def _scene_dst_spring() -> None:
    _scene_dst_walk((2026, 3, 29, 0, 0, 0), (2026, 3, 30, 12, 0, 0))


def _scene_yday_null() -> None:
    _reset()
    meter = _prime(_epoch(2026, 10, 14, 10, 0, 0))
    _inject_at(_epoch(2026, 10, 14, 10, 0, 20), meter + 10)


SCENES = {
    "cold_start_503.json": (_scene_cold, True),
    "unauthenticated_401.json": (_scene_unauth, False),
    "stale_retained_504.json": (_scene_retained, True),
    "no_energy_hours_503.json": (_scene_no_hours, True),
    "yesterday_and_today_priced.json": (_scene_a, True),
    "past_empty_partial_null_totals.json": (_scene_absorb, True),
    "measured_zero_hour_priced_zero.json": (_scene_b, True),
    "row_sum_differs_from_day_price.json": (_scene_row_sum, True),
    "dst_fall_back_25h_yesterday.json": (_scene_dst_fall, True),
}


def _get(path=PATH, headers=H, params=None):
    return _client().get(path, headers=headers, params=params)


def _pair():
    c = _client()
    return c.get(PATH, headers=H), c.get(HOURS, headers=H)


def _assert_parity(cost, hours):
    assert cost.status_code == hours.status_code
    if cost.status_code != 200:
        assert cost.json() == hours.json()
        return
    cb, hb = cost.json(), hours.json()
    assert cb["tz"] == hb["tz"]
    assert cb["as_of"] == hb["as_of"]
    assert (cb["yesterday"] is None) == (hb["yesterday"] is None)
    for key in ("today", "yesterday"):
        cd, hd = cb[key], hb[key]
        if hd is None:
            continue
        for field in ("day", "day_start", "total", "partial", "since"):
            assert cd[field] == hd[field]
        assert len(cd["buckets"]) == len(hd["buckets"])
        for cbkt, hbkt in zip(cd["buckets"], hd["buckets"]):
            for field in HOURS_BUCKET_KEYS:
                assert cbkt[field] == hbkt[field]
            unknown = hbkt["wh"] == 0 and hbkt["partial"] is True
            assert (cbkt["energy_eur"] is None) == unknown


# N-3: AST single-lock / zero-await MUST be the first test in this file.
def test_m17_single_lock_no_await():
    src = (ROOT / "app/energy_hours_cost.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    snap = next(
        n for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "get_energy_hours_cost_snapshot"
    )
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1
    inner = withs[0]
    awaits = [n for n in ast.walk(inner) if isinstance(n, ast.Await)]
    assert awaits == []
    nested = [n for n in ast.walk(inner) if isinstance(n, ast.AsyncWith) and n is not inner]
    assert nested == []
    dumped = ast.dump(inner)
    assert "snapshot_hours" in dumped
    assert "build_energy_hours_cost" not in dumped
    lock_src = ast.dump(inner.items[0].context_expr)
    assert "_lock" in lock_src
    fn = src[src.index("async def get_energy_hours_cost_snapshot"):]
    lock_at = fn.index("async with mc._lock:")
    build_at = fn.index("return build_energy_hours_cost(")
    locked = fn[lock_at:build_at]
    assert "snapshot_hours" in locked
    locked_code = "\n".join(
        line for line in locked.splitlines() if not line.lstrip().startswith("#")
    )
    assert "await " not in locked_code
    assert inspect.iscoroutinefunction(ehc.get_energy_hours_cost_snapshot)

    _scene_a()
    value = mc.get_last_energy_wh()

    async def _smoke():
        async def _ingest():
            mc.inject_live_for_tests("energy_wh", str(int(value) + 1))

        body, _ = await asyncio.gather(
            ehc.get_energy_hours_cost_snapshot(value),
            _ingest(),
        )
        return body

    try:
        body = asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))
    except TimeoutError as exc:
        raise AssertionError("nested-lock mutant hung past 5.0 s") from exc
    assert body is not None
    assert list(body) == TOP_KEYS


def test_unit_ordered_keys_and_pricing_literals():
    hours_body = {
        "tz": "Europe/Lisbon",
        "as_of": "2026-10-14T02:10:10+01:00",
        "today": {
            "day": "2026-10-14",
            "day_start": "2026-10-14T00:00:00+01:00",
            "total": 0.1,
            "partial": True,
            "since": "2026-10-14T00:10:00+01:00",
            "buckets": [
                {"start": "2026-10-14T00:00:00+01:00", "kwh": 0.0, "wh": 40, "partial": True, "in_progress": False},
                {"start": "2026-10-14T01:00:00+01:00", "kwh": 0.0, "wh": 0, "partial": False, "in_progress": False},
                {"start": "2026-10-14T02:00:00+01:00", "kwh": 0.0, "wh": 0, "partial": True, "in_progress": True},
            ],
        },
        "yesterday": None,
    }
    before = copy.deepcopy(hours_body)
    out = ehc.build_energy_hours_cost(hours_body)
    assert hours_body == before
    assert list(out) == TOP_KEYS
    assert list(out["prices"]) == PRICE_KEYS
    assert list(out["today"]) == DAY_KEYS
    for row in out["today"]["buckets"]:
        assert list(row) == BUCKET_KEYS
    assert out["schema_version"] == 1
    assert out["yesterday"] is None
    assert out["today"]["buckets"][0]["energy_eur"] == 0.01
    assert out["today"]["buckets"][1]["energy_eur"] == 0.0
    assert out["today"]["buckets"][2]["energy_eur"] is None
    assert out["prices"]["energy_eur_per_kwh"] == 0.1638
    assert out["prices"]["power_eur_per_day"] == 0.2833
    assert out["prices"]["source"] == "bill_check"
    assert out["prices"]["vat_included"] is False
    assert out["prices"]["rounding"] == ROUNDING
    assert float(bc.EDP_ENERGY_EUR_PER_KWH) == 0.1638
    assert float(bc.EDP_POWER_EUR_PER_DAY) == 0.2833
    for wh, eur in (
        (7, 0.0), (30, 0.0), (31, 0.01), (40, 0.01), (50, 0.01),
        (84, 0.01), (250, 0.04), (350, 0.06), (25000, 4.10),
    ):
        assert ehc.price_wh(wh) == eur


def test_m1_auth_first():
    _scene_cold()
    r = _get(headers={})
    assert r.status_code == 401
    assert r.json() == {"detail": "Missing or invalid Authorization header"}
    assert r.headers.get("www-authenticate") == "Bearer"
    r2 = _get(headers={"Authorization": "Bearer wrong-token"})
    assert r2.status_code == 401
    assert r2.json() == {"detail": "Invalid token"}
    saved = os.environ.get("MAGNETO_API_TOKEN")
    os.environ["MAGNETO_API_TOKEN"] = ""
    try:
        r3 = _get()
        assert r3.status_code == 500
        assert r3.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}
    finally:
        if saved is None:
            os.environ.pop("MAGNETO_API_TOKEN", None)
        else:
            os.environ["MAGNETO_API_TOKEN"] = saved
    _scene_retained()
    r4 = _get(headers={})
    assert r4.status_code == 401
    assert r4.json() == {"detail": "Missing or invalid Authorization header"}


def test_m2_cold_start_literal():
    _scene_cold()
    r = _get()
    assert r.status_code == 503
    assert r.json() == {"detail": "no energy_wh yet"}
    h = _get(HOURS)
    assert h.status_code == 503 and h.json() == r.json()


def test_m3_stale_504_literals(monkeypatch):
    _scene_retained()
    r = _get()
    assert r.status_code == 504
    assert r.json() == {"detail": "energy_wh stale: retained value, age unknown (ttl 30 s)"}

    _scene_a()
    mono = {"v": 10_000.0}
    monkeypatch.setattr(mc, "_clock", lambda: mono["v"])
    value = int(mc.get_last_energy_wh())
    mc.inject_live_for_tests("energy_wh", str(value))
    mono["v"] = 10_031.0
    r = _get()
    assert r.status_code == 504
    assert r.json() == {"detail": "energy_wh stale: last update 31 s ago (ttl 30 s)"}

    _reset()
    wall = _epoch(2026, 10, 14, 2, 10, 10)
    monkeypatch.setattr(time, "time", lambda: wall)
    et.set_wall_time_for_tests(lambda: wall)
    mc._last_energy_wh = 1_234_567.0
    mc._restored_wall["energy_wh"] = wall - 90.0
    r = _get()
    assert r.status_code == 504
    assert r.json() == {"detail": "energy_wh stale: restored, last update 90 s ago"}

    _scene_a()
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    mono = {"v": 5_000.0}
    monkeypatch.setattr(mc, "_clock", lambda: mono["v"])
    mc.mark_link_up_for_tests()
    mc._mark_link_down()
    mono["v"] = 5_040.0
    r = _get()
    assert r.status_code == 504
    assert r.json() == {"detail": "energy_wh stale: mqtt link down 40 s (grace 15 s)"}


def test_m4_error_order(monkeypatch):
    _scene_cold()
    r = _get()
    assert r.status_code == 503
    assert r.json() == {"detail": "no energy_wh yet"}

    _scene_retained()
    et.reset_for_tests()
    eh.reset_for_tests()
    r = _get()
    assert r.status_code == 504
    assert r.json()["detail"].startswith("energy_wh stale:")
    h = _get(HOURS)
    assert (r.status_code, r.json()) == (h.status_code, h.json())


def test_m5_no_hours_literal():
    _scene_no_hours()
    r = _get()
    assert r.status_code == 503
    assert r.json() == {"detail": "no energy hours yet"}
    h = _get(HOURS)
    assert h.status_code == 503 and h.json() == r.json()


def test_m6_unknown_hour_null():
    _scene_absorb()
    body = _get().json()
    assert all(b["energy_eur"] is None for b in body["today"]["buckets"])
    assert all(b["wh"] == 0 and b["partial"] is True for b in body["today"]["buckets"])
    assert body["today"]["energy_eur"] is None
    assert body["today"]["hours_priced"] == 0
    assert body["yesterday"] is not None
    assert all(b["energy_eur"] is None for b in body["yesterday"]["buckets"])
    assert body["yesterday"]["energy_eur"] is None


def test_m7_measured_zero_is_zero():
    _scene_b()
    body = _get().json()
    zeros = [b for b in body["today"]["buckets"] if b["wh"] == 0 and b["partial"] is False]
    assert zeros
    assert all(b["energy_eur"] == 0.0 for b in zeros)
    hit = [b for b in body["today"]["buckets"] if b["wh"] == 84]
    assert hit and hit[0]["energy_eur"] == 0.01


def test_m8_partial_with_wh_priced():
    _scene_a()
    body = _get().json()
    row = next(b for b in body["yesterday"]["buckets"] if b["wh"] == 250)
    assert row["partial"] is True
    assert row["energy_eur"] == 0.04


def test_m9_raw_wh_not_tenths():
    _scene_row_sum()
    body = _get().json()
    priced = [b for b in body["today"]["buckets"] if b["wh"] == 40]
    assert len(priced) == 3
    assert all(b["kwh"] == 0.0 for b in priced)
    assert all(b["energy_eur"] == 0.01 for b in priced)


def test_m10_decimal_half_up():
    assert ehc.price_wh(25000) == 4.10
    assert round(25000 / 1000 * 0.1638, 2) == 4.09


def test_m11_tariff_pin():
    _scene_a()
    body = _get().json()
    assert body["prices"]["energy_eur_per_kwh"] == 0.1638
    assert body["prices"]["power_eur_per_day"] == 0.2833
    got = hashlib.sha256((ROOT / "app/bill_check.py").read_bytes()).hexdigest()
    assert got == FROZEN["app/bill_check.py"]
    assert bc.EDP_ENERGY_EUR_PER_KWH == __import__("decimal").Decimal("0.1638")


def test_m12_rows_sum_to_day():
    _scene_row_sum()
    body = _get().json()
    rows = [b["energy_eur"] for b in body["today"]["buckets"] if b["energy_eur"] is not None]
    assert body["today"]["energy_eur"] == 0.03
    assert round(sum(x for x in rows), 2) == 0.03
    assert ehc.price_wh(120) == 0.02


def test_m13_no_priced_hour_null_total():
    _scene_absorb()
    body = _get().json()
    assert body["today"]["hours_priced"] == 0
    assert body["today"]["energy_eur"] is None
    assert body["yesterday"]["energy_eur"] is None


def test_m14_no_power_eur_in_rows_or_days():
    _scene_a()
    body = _get().json()
    blob = json.dumps(body)
    assert "power_eur" not in blob.replace("power_eur_per_day", "")
    assert "total_eur" not in blob
    for day in (body["today"], body["yesterday"]):
        assert "power_eur" not in day
        assert "total_eur" not in day
        for row in day["buckets"]:
            assert "power_eur" not in row
            assert "total_eur" not in row
    assert body["today"]["energy_eur"] == 0.11
    assert body["yesterday"]["energy_eur"] == 0.2


def test_m15_dst_counts():
    _scene_dst_spring()
    body = _get().json()
    assert body["yesterday"]["day"] == "2026-03-29"
    assert len(body["yesterday"]["buckets"]) == 23
    hours = _get(HOURS).json()
    assert len(hours["yesterday"]["buckets"]) == 23

    _scene_dst_fall()
    body = _get().json()
    assert body["yesterday"]["day"] == "2026-10-25"
    assert len(body["yesterday"]["buckets"]) == 25
    starts = [b["start"] for b in body["yesterday"]["buckets"]]
    assert "2026-10-25T01:00:00+01:00" in starts
    assert "2026-10-25T01:00:00+00:00" in starts


def test_m16_parity_under_TZ_Los_Angeles(monkeypatch):
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    try:
        _scene_a()
        cost, hours = _pair()
        _assert_parity(cost, hours)
        assert cost.json()["as_of"] == "2026-10-14T02:10:10+01:00"
        assert cost.json()["tz"] == "Europe/Lisbon"
        for row in cost.json()["today"]["buckets"]:
            assert row["start"].endswith("+01:00")
    finally:
        monkeypatch.delenv("TZ", raising=False)
        time.tzset()


def test_m18_read_only_immutability():
    _scene_a()
    before_hours = eh.export_for_persist()
    before_events = list(mc._events)
    hours_body = eh.snapshot_hours(mc.get_last_energy_wh())
    frozen_body = copy.deepcopy(hours_body)
    ehc.build_energy_hours_cost(hours_body)
    assert hours_body == frozen_body
    r = _get()
    assert r.status_code == 200
    assert eh.export_for_persist() == before_hours
    assert list(mc._events) == before_events
    src = (ROOT / "app/energy_hours_cost.py").read_text(encoding="utf-8")
    assert "._days" not in src
    assert "_events" not in src


def test_m19_headers_and_405():
    _scene_a()
    r = _get()
    assert r.status_code == 200
    assert r.headers.get("content-type", "").startswith("application/json")
    assert "cache-control" not in {k.lower() for k in r.headers}
    c = _client()
    for meth in ("post", "put", "patch", "delete"):
        resp = getattr(c, meth)(PATH, headers=H)
        assert resp.status_code == 405
        assert resp.json() == {"detail": "Method Not Allowed"}
    stray = _get(params={"days": "x", "limit": 999})
    assert stray.status_code == 200
    assert stray.content == r.content


def test_m20_exact_ordered_keys_and_components():
    _scene_a()
    body = _get().json()
    assert list(body) == TOP_KEYS
    assert list(body["prices"]) == PRICE_KEYS
    for day in (body["today"], body["yesterday"]):
        assert list(day) == DAY_KEYS
        for row in day["buckets"]:
            assert list(row) == BUCKET_KEYS
    spec = _client().get("/openapi.json", headers=H).json()
    golden = json.loads((ROOT / "tests/fixtures/v121_openapi_main.json").read_text(encoding="utf-8"))
    assert spec["components"] == golden["components"]
    assert spec["info"]["version"] == api.app.version
    assert len(spec["paths"]) == 77
    assert list(spec["paths"][PATH]) == ["get"]
    schema = spec["paths"][PATH]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    assert schema.get("type") == "object"
    assert spec["paths"][PATH]["get"].get("parameters")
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
    assert main.index('@app.get("/telemetry/mystique/energy/hours")') < main.index(
        '@app.get("/telemetry/mystique/energy/hours/cost")') < main.index(
        '@app.get("/telemetry/mystique/energy/days")')
    assert ('version="' + api.app.version + '"') in main
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.125 — GET /telemetry/sabretooth/dht/continuity (0.132.0)" in readme
    assert "## v1.128 — GET /telemetry/mystique/energy/hours/cost (0.133.0)" in readme
    assert readme.index("## v1.125") < readme.index("## v1.128")
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    assert len(mc.TOPICS) == 51


def test_parity_p1_to_p8():
    scenes = (
        _scene_cold, _scene_retained, _scene_no_hours, _scene_a, _scene_b, _scene_b2,
        _scene_absorb, _scene_dst_spring, _scene_dst_fall, _scene_yday_null, _scene_row_sum,
    )
    hours_bodies = []
    for setup in scenes:
        setup()
        hours_before = _get(HOURS)
        cost, hours = _pair()
        _assert_parity(cost, hours)
        hours_after = _get(HOURS)
        assert hours_before.content == hours_after.content
        hours_bodies.append(hours.content)
    _scene_yday_null()
    assert _get().json()["yesterday"] is None
    assert _get(HOURS).json()["yesterday"] is None
    _scene_b2()
    cur = [b for b in _get().json()["today"]["buckets"] if b["in_progress"]]
    assert len(cur) == 1
    assert cur[0]["wh"] == 0 and cur[0]["partial"] is False
    assert cur[0]["energy_eur"] == 0.0


def test_scene_a_literals():
    _scene_a()
    body = _get().json()
    y = body["yesterday"]
    t = body["today"]
    assert y["hours_priced"] == 4 and y["hours_unpriced"] == 20
    assert [b["energy_eur"] for b in y["buckets"] if b["energy_eur"] is not None] == [0.04, 0.06, 0.04, 0.06]
    assert y["energy_eur"] == 0.2
    assert t["hours_priced"] == 3 and t["hours_unpriced"] == 0
    assert [b["energy_eur"] for b in t["buckets"]] == [0.04, 0.06, 0.01]
    assert t["energy_eur"] == 0.11
    assert body["as_of"] == "2026-10-14T02:10:10+01:00"


def test_frozen_sha256_pins_and_source_guards():
    assert len(FROZEN) == 128
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    src = (ROOT / "app/energy_hours_cost.py").read_text(encoding="utf-8")
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "import os", "requests", "httpx"):
        assert bad not in src, bad
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    for rel in (
        "app/energy_hours_cost.py",
        "app/main.py",
        "tests/test_energy_hours_cost.py",
        "README.md",
    ):
        assert b"\r" not in (ROOT / rel).read_bytes()


@pytest.mark.parametrize("name", list(SCENES))
def test_fixtures_match_live_bytes(name):
    setup, authed = SCENES[name]
    setup()
    headers = H if authed else {}
    r = _client().get(PATH, headers=headers)
    raw = (FIX / name).read_bytes()
    assert r.content == raw
