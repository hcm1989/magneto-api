"""v1.140 - GET /telemetry/sabretooth/link-health/sessions.

In-process TestClient. Dummy bearer. Frozen clocks. First test is the AST
single-lock / copy-inside-lock / zero-await check. Covers LHS1..LHS20, P1..P10,
read-only non-mutation, sibling-route invariance, 10 JSON fixtures, 171 frozen
SHA-256 pins, and mutant kills M1..M28. Fixture bytes are live TestClient output
recorded with those frozen clocks: compact JSON (separators=(",", ":")), UTF-8,
no trailing newline.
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
from app import sabretooth_link_sessions as sls
from app.sabretooth_link import TOPIC

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/v1140_link_health_sessions"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/telemetry/sabretooth/link-health/sessions"
AGG = "/telemetry/sabretooth/link-health"
TRANS = "/telemetry/sabretooth/link-health/transitions"
STATUS = "/telemetry/sabretooth/status"
LISBON = ZoneInfo("Europe/Lisbon")
WALL = 1798070400.125
MONO = 50_000.0
TOP_KEYS = [
    "schema_version", "source", "topic", "as_of", "as_of_t", "state", "stale_reason",
    "window_s", "limit", "covered_s", "complete", "total_sessions", "returned",
    "truncated", "order", "summary", "open_session", "counter", "api_mqtt", "sessions",
]
SUMMARY_KEYS = ["complete", "last_s", "min_s", "median_s", "max_s"]
ITEM_KEYS = [
    "seq", "started_at", "started_t", "ended_at", "ended_t", "duration_s", "ended_age_s",
]
OPEN_KEYS = ["started_at", "started_t", "elapsed_s"]
COUNTER_KEYS = ["boot_t", "start", "uptime_s", "first_status_at", "memory_only", "reset_on_restart"]
API_MQTT_KEYS = ["link", "down_for_s", "grace_s", "disconnects_total"]
LOCKED_ATTRS = {
    "_st_link", "sessions", "_session_start", "start_mono", "start_wall",
    "first_status_wall", "disconnects_total", "_clock", "time", "link_down_for_s", "state",
}
BANNED_CALLS = {
    "snapshot", "_prune", "_push", "on_status", "on_api_link_down", "on_api_link_up",
}
TOPICS_SHA = "2dacfdcfd97273728302c9bf731d82c748e2e39c26969f6b0303eb00d40c046f"
FIXTURE_SHA = {
    "01_cold_start_empty.json": (688, "4ca7f9f62301e6ba27a3de72bbe8013798440df634556d0ff48abc00f9b2a987"),
    "02_baseline_online_only.json": (709, "2cf09e74a00fc4aac4b37bf2e52a1782acf41b3a18848c48072e8977a7085e21"),
    "03_three_sessions_newest_first.json": (1245, "1057977212fa43cb6f525953ce85f5d87eaf3d97dd206c958158fa902a2f0a9f"),
    "04_limit_truncated.json": (1062, "c8b3c49a795a60b17633b1d46f1b885e4042698849faa4c588246d2bfa02d52a"),
    "05_narrow_window.json": (879, "238ce171666181f851dc8716d171ee0f28e95bb9a8d26de1a67f36e8bb8089da"),
    "06_open_session_in_progress.json": (1326, "e38cd61c907eab0001146b893ca5715af7256b136a13b1be68b7e759474bcc02"),
    "07_baseline_started_not_complete.json": (710, "2990a8f99c28fb12e3a05e33f22adc05257defceeb6b8aea1fe053221665746e"),
    "08_api_gap_not_complete.json": (710, "c701e2d6db8d6ac475c1b008c12a561a9fab4e50bfa22678de053161cc5861d4"),
    "09_unauthorized_missing_header.json": (52, "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef"),
    "10_unauthorized_invalid_token.json": (26, "947442391553f0f9e3112e6cf5ffe068350ca91d21705b4dd9b4c9b2d984061f"),
}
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
    "app/energy_hours_cost.py": "13d05e6282914d93b73544b3bfe75495cd731db15ad11a34bf914c1c4a987b16",
    "app/energy_midnights.py": "14d707fb18a3381bf3e3cd11a6ba467a405da1d46320aee372108c130801b02c",
    "app/energy_months.py": "ba8c8e118640b08a49891e56938200e7b94cdded4c6c379c963b9d7af9519330",
    "app/energy_months_cost.py": "9e98a340d2e58a92452d2e27cf89ca56924618c39d4d5108070183ddd09a6761",
    "app/energy_pending.py": "06f05d2716b680278fcda47b60a222363a6b75f3cda66b132838c5945df35803",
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
    "app/loadshed_active.py": "a1627e01c03909cf248c992ea27c153873b9418c0cd6ddc7680e270195b57d5a",
    "app/loadshed_config.py": "10e6cc56dd5af49ddc497518cc81a6d1714cb1a2d4302a4f5cf2d51dfedf4462",
    "app/loadshed_dryrun_table.py": "48667ecaa5b5eac15f033d63aa338ebf65071fbda1448bf8ef2193235c75dc46",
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
    "tests/fixtures/v1128_energy_hours_cost/cold_start_503.json": "8da953f5337ff4de6ef235cea966e76615a3455dbf9bd113932cb1573d29966a",
    "tests/fixtures/v1128_energy_hours_cost/dst_fall_back_25h_yesterday.json": "96447e2acd7877a488296cfdef75d5814e993e166486ef95fa8418c5e383d4da",
    "tests/fixtures/v1128_energy_hours_cost/measured_zero_hour_priced_zero.json": "15cc47c2a161b98e29908d57ab8b1bf3eacfdd9895eab45c841a5901327ae737",
    "tests/fixtures/v1128_energy_hours_cost/no_energy_hours_503.json": "2c6750a942ddc63d775973ec8cdff42d1f12d62d6e7cbbced7b30428a76c9138",
    "tests/fixtures/v1128_energy_hours_cost/past_empty_partial_null_totals.json": "3b98587ec73e96f3460a2dcf332d5b380e0a1e978f7d74db815a7d5d18383875",
    "tests/fixtures/v1128_energy_hours_cost/row_sum_differs_from_day_price.json": "8dcb8820e6006ec5ee9131ec3d1715226ddb9252061c7b6ddf49313841056f11",
    "tests/fixtures/v1128_energy_hours_cost/stale_retained_504.json": "694976308c7c3da92597bd075de8c88998e33639fa7631e4889f371544de93e6",
    "tests/fixtures/v1128_energy_hours_cost/unauthenticated_401.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
    "tests/fixtures/v1128_energy_hours_cost/yesterday_and_today_priced.json": "18189da2b6d7258d67ed6888213a94c5cbb8986e9e4f5ca8399adf7464e48ab0",
    "tests/fixtures/v1131_loadshed_dryrun_table/bad_mode_off_empty_200.json": "0b1cadf49ea46fcbf2d39a3f14c76c001f0193b9f9c5fc8be176fec0dafa3acf",
    "tests/fixtures/v1131_loadshed_dryrun_table/dryrun_bad_table_200.json": "af37bd6ac5da8ca0629037c2c21e6ff9dc52c6ac0ad0f3bc7679fb423c313465",
    "tests/fixtures/v1131_loadshed_dryrun_table/dryrun_default_table_200.json": "ac39244bbee216330914ada72a2ab166dc8f58bc26b76de3bf67a475b0dbefa6",
    "tests/fixtures/v1131_loadshed_dryrun_table/dryrun_missing_table_held_no_table_200.json": "05df5918706175b3e6f7dbace51bd527dd8bcf8e93569bd2b415c69f64700e0c",
    "tests/fixtures/v1131_loadshed_dryrun_table/dryrun_unsorted_never_shed_dropped_200.json": "ceb1b420513dd63deece324badc052ae6ef06ed8ece2bf821abd99cb3c7cfca5",
    "tests/fixtures/v1131_loadshed_dryrun_table/held_mode_manual_200.json": "5bf2772c0610c06e170bf14c18950df50785a587530675959167c5c113c6dda8",
    "tests/fixtures/v1131_loadshed_dryrun_table/invalid_token_401.json": "947442391553f0f9e3112e6cf5ffe068350ca91d21705b4dd9b4c9b2d984061f",
    "tests/fixtures/v1131_loadshed_dryrun_table/labels_unicode_defaults_200.json": "a9fdd6e64d7486ce7bf352c47c6d9a8314bc0b757300702a932164e99d578d49",
    "tests/fixtures/v1131_loadshed_dryrun_table/mode_off_empty_200.json": "89336c578ce1187923c90bddd4908f40d6f093ba20f730171fa0c9b5903c8cc9",
    "tests/fixtures/v1131_loadshed_dryrun_table/unauthenticated_401.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
    "tests/fixtures/v1134_mystique_energy_pending/01_idle_no_baseline.json": "f2e375d3285fc565db766a1178c845ebf60166e3c9ad1ff99b59d76bda630e95",
    "tests/fixtures/v1134_mystique_energy_pending/02_idle_with_baseline.json": "332128aff643e82a9671d5bd6a0ef291746d99a502ec2a8a340475b1bf61ff02",
    "tests/fixtures/v1134_mystique_energy_pending/03_pending_up_count1_fresh.json": "8381f1890128d2899fa1f4cbf9117860a6ba19e9c974218f9a3ba8be04829efc",
    "tests/fixtures/v1134_mystique_energy_pending/04_pending_up_count2_climbed.json": "998feeb91390f32f876951dec52045898c40c40e7dd674f13c01d72184e028ab",
    "tests/fixtures/v1134_mystique_energy_pending/05_pending_down_reset_count2_span_ready.json": "38f1ff36cf61d7be98b77de41872fb931434ea64b6a7af737f091d6b7a5c892c",
    "tests/fixtures/v1134_mystique_energy_pending/06_pending_count3_waiting_span.json": "e3111b5a62dd5c01959c9ed16a43fa4c4f562c2ee013eeb3b1d11f0fcf072fa1",
    "tests/fixtures/v1134_mystique_energy_pending/07_pending_expired_non_mutating.json": "8fee093e6c0d5f314053cecece6066021b108730e10772d767f59a7b07f97f99",
    "tests/fixtures/v1134_mystique_energy_pending/08_pending_no_accepted_baseline.json": "d9e3ce38b3d12789f66d5eaba340b9f03199ad19a9d13ef0a096370e3aaeaf8f",
    "tests/fixtures/v1134_mystique_energy_pending/09_unauthorized_missing_header.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
    "tests/fixtures/v1134_mystique_energy_pending/10_unauthorized_invalid_token.json": "947442391553f0f9e3112e6cf5ffe068350ca91d21705b4dd9b4c9b2d984061f",
    "tests/fixtures/v1137_loadshed_dryrun_active/01_idle_dryrun_boot.json": "5ccd8a2523df007118c08f9647c6bdc7b6d4606d9367563d32f62a676112e806",
    "tests/fixtures/v1137_loadshed_dryrun_active/02_mode_off_empty.json": "8e787658653407102437ec5ec95ef6145ff7c859b8003f8aa8156cc33a778f69",
    "tests/fixtures/v1137_loadshed_dryrun_active/03_single_active_raised.json": "0fc2fa4e34bf3bf4a6dd9312b825ecce3cfe87de5de77ba879068597519bad8d",
    "tests/fixtures/v1137_loadshed_dryrun_active/04_multiple_active_raised.json": "72a6ae84e144d8f7db4aa59c37d340bc2ac62775a08384395a9c39714fe9a618",
    "tests/fixtures/v1137_loadshed_dryrun_active/05_priority_min_on_skip.json": "07d8fe183b4081deeba5ea1c786aa75d40c9ac423d5bb6b5bdd2531f7e3210f5",
    "tests/fixtures/v1137_loadshed_dryrun_active/06_restore_cooldown_blocked.json": "46a0e3d8d46051015b1d7f49fc8724779f38870168dfcd12ef2e314a92b19d66",
    "tests/fixtures/v1137_loadshed_dryrun_active/07_min_off_blocked.json": "5cde29d52653d861818df8360bb4e20cae5155e76ef6a737d17330b7fd931bcc",
    "tests/fixtures/v1137_loadshed_dryrun_active/08_gate_held_frozen_non_mutating.json": "c113579a3e9c98c5ea4744d4f34123a1e6d37ba6d63a78b0c81b9481b3b19bf6",
    "tests/fixtures/v1137_loadshed_dryrun_active/09_unauthorized_missing_header.json": "a10d58061396f366e40ef4525d28c11882b6fbaea2495b272fe1d47195dd75ef",
    "tests/fixtures/v1137_loadshed_dryrun_active/10_unauthorized_invalid_token.json": "947442391553f0f9e3112e6cf5ffe068350ca91d21705b4dd9b4c9b2d984061f",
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
    et.set_wall_time_for_tests(lambda: clk.wall)
    return clk


def _boot(monkeypatch, *, uptime: float = 100_000.0) -> Clock:
    clk = _freeze(monkeypatch)
    mc.reset_for_tests()
    et.reset_for_tests()
    start_mono = clk.mono - float(uptime)
    start_wall = clk.wall - float(uptime)
    mc._st_link.start_mono = start_mono
    mc._st_link.start_wall = start_wall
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
    _freeze(monkeypatch, clk)
    return clk


def _scene_three(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 400.0, WALL - 400.0)
    _up(clk)
    clk.set(MONO - 390.0, WALL - 390.0)
    _status(clk, "offline", retain=True, first=True)
    clk.set(MONO - 300.0, WALL - 300.0)
    _status(clk, "online")
    clk.set(MONO - 280.0, WALL - 280.0)
    _status(clk, "offline")
    clk.set(MONO - 200.0, WALL - 200.0)
    _status(clk, "online")
    clk.set(MONO - 150.0, WALL - 150.0)
    _status(clk, "offline")
    clk.set(MONO - 60.0, WALL - 60.0)
    _status(clk, "online")
    clk.set(MONO - 55.25, WALL - 55.25)
    _status(clk, "offline")
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    return clk


def _scene_open(monkeypatch):
    clk = _scene_three(monkeypatch)
    clk.set(MONO - 30.0, WALL - 30.0)
    _freeze(monkeypatch, clk)
    _status(clk, "online")
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    return clk


def _scene_baseline_started(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 100.0, WALL - 100.0)
    _up(clk)
    clk.set(MONO - 90.0, WALL - 90.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 30.0, WALL - 30.0)
    _status(clk, "offline")
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    return clk


def _scene_api_gap(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 100.0, WALL - 100.0)
    _up(clk)
    clk.set(MONO - 90.0, WALL - 90.0)
    _status(clk, "offline", retain=True, first=True)
    clk.set(MONO - 70.0, WALL - 70.0)
    _status(clk, "online")
    clk.set(MONO - 50.0, WALL - 50.0)
    _down()
    clk.set(MONO - 40.0, WALL - 40.0)
    _up(clk)
    clk.set(MONO - 30.0, WALL - 30.0)
    _status(clk, "online", retain=True, first=True)
    clk.set(MONO - 10.0, WALL - 10.0)
    _status(clk, "offline")
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    return clk


def _scene_link_down_past_grace(monkeypatch):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    clk = _boot(monkeypatch)
    clk.set(MONO - 400.0, WALL - 400.0)
    _up(clk)
    clk.set(MONO - 390.0, WALL - 390.0)
    _status(clk, "offline", retain=True, first=True)
    clk.set(MONO - 300.0, WALL - 300.0)
    _status(clk, "online")
    clk.set(MONO - 280.0, WALL - 280.0)
    _status(clk, "offline")
    clk.set(MONO - 30.0, WALL - 30.0)
    _down()
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    return clk


def _tracker_state():
    t = mc._st_link
    return {
        "ring": list(t.ring),
        "sessions": list(t.sessions),
        "session_start": t._session_start,
        "anchor": (t._anchor.obs, t._anchor.api_down),
        "cap_dropped": t._cap_dropped_mono,
        "counters": (
            t.online_to_offline, t.offline_to_online, t.repeat_online, t.repeat_offline,
            t.baseline_messages, t.changed_across_api_gap, t.rejected_payloads,
            t.disconnects_total, t.last_known_state, t.first_status_wall,
        ),
        "events": list(mc._events),
        "session_start_id": id(t.sessions),
    }


def _assert_p(body, *, window_s=None, limit=None):
    assert list(body) == TOP_KEYS
    assert body["schema_version"] == 1
    assert body["source"] == "sabretooth_link_sessions"
    assert body["topic"] == TOPIC
    assert list(body["summary"]) == SUMMARY_KEYS
    assert list(body["counter"]) == COUNTER_KEYS
    assert list(body["api_mqtt"]) == API_MQTT_KEYS
    if body["open_session"] is not None:
        assert list(body["open_session"]) == OPEN_KEYS
        assert body["open_session"]["elapsed_s"] >= 0
    for row in body["sessions"]:
        assert list(row) == ITEM_KEYS
        assert row["duration_s"] >= 0
        assert row["ended_age_s"] >= 0
        assert row["ended_age_s"] <= body["window_s"] + 0.05
    assert body["returned"] == len(body["sessions"]) == min(body["total_sessions"], body["limit"])
    assert body["truncated"] is (body["total_sessions"] > body["limit"])
    assert body["summary"]["complete"] == body["total_sessions"]
    ended = [row["ended_t"] for row in body["sessions"]]
    assert ended == sorted(ended, reverse=True)
    seqs = [row["seq"] for row in body["sessions"]]
    if seqs:
        assert seqs[0] == body["total_sessions"] or body["truncated"]
        assert seqs == list(range(seqs[0], seqs[0] - len(seqs), -1))
        if not body["truncated"]:
            assert seqs[0] == body["total_sessions"]
            assert seqs[-1] == 1
    if window_s is not None:
        assert body["window_s"] == window_s
    if limit is not None:
        assert body["limit"] == limit
    json.dumps(body, allow_nan=False)


# AST single-lock / copy-inside-lock / zero-await MUST be the first test in this file.
def test_single_lock_no_await(monkeypatch):
    src = (ROOT / "app/sabretooth_link_sessions.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    snap = next(
        n for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "get_sabretooth_link_sessions_snapshot"
    )
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1
    inner = withs[0]
    lock_src = ast.dump(inner.items[0].context_expr)
    assert "_lock" in lock_src
    awaits = [n for n in ast.walk(inner) if isinstance(n, ast.Await)]
    assert awaits == []
    nested = [n for n in ast.walk(inner) if isinstance(n, ast.AsyncWith) and n is not inner]
    assert nested == []

    def _attr_names(nodes):
        names = set()
        for root in nodes:
            for n in ast.walk(root):
                if isinstance(n, ast.Attribute):
                    names.add(n.attr)
        return names

    inside = _attr_names(inner.body)
    for name in LOCKED_ATTRS:
        assert name in inside, name

    with_ids = {id(n) for n in ast.walk(inner)}
    outside = set()
    outside_all = set()
    for n in ast.walk(snap):
        if isinstance(n, ast.Attribute):
            if id(n) not in with_ids:
                outside_all.add(n.attr)
            if id(n) not in with_ids and n.attr in LOCKED_ATTRS:
                outside.add(n.attr)
    assert outside == set()
    # Prototype: locked reads live in withs[0].body; _lock / grace / zone sit outside it.
    body_ids = {id(n) for stmt in inner.body for n in ast.walk(stmt)}
    outside_body = {
        n.attr for n in ast.walk(snap)
        if isinstance(n, ast.Attribute) and id(n) not in body_ids
    }
    assert {"_lock", "link_grace_s", "load_zone"} <= outside_body
    assert inspect.iscoroutinefunction(sls.get_sabretooth_link_sessions_snapshot)

    called = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Call):
            fn = n.func
            if isinstance(fn, ast.Name):
                called.add(fn.id)
            elif isinstance(fn, ast.Attribute):
                called.add(fn.attr)
    assert called.isdisjoint(BANNED_CALLS)
    assert "time.time()" not in src.split("def build_link_health_sessions", 1)[1].split(
        "async def get_sabretooth_link_sessions_snapshot", 1
    )[0]
    assert "time.monotonic()" not in src.split("def build_link_health_sessions", 1)[1].split(
        "async def get_sabretooth_link_sessions_snapshot", 1
    )[0]

    clk = _scene_three(monkeypatch)

    async def _smoke():
        async def _reader():
            return await sls.get_sabretooth_link_sessions_snapshot(86400, 200)

        async def _writer():
            async with mc._lock:
                mc._st_link.on_status("online", False, False, clk.mono, clk.wall)
                mc._st_link.on_status("offline", False, False, clk.mono, clk.wall)

        return await asyncio.gather(_reader(), _writer(), _reader(), _writer())

    t0 = time.perf_counter()
    try:
        results = asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))
    except TimeoutError as exc:
        raise AssertionError("nested-lock mutant hung past 5.0 s") from exc
    elapsed = time.perf_counter() - t0
    assert elapsed < 5.0
    assert results[0] is not None and results[2] is not None
    assert list(results[0]) == TOP_KEYS
    print(f"concurrency_smoke_s={elapsed:.4f}")


def test_lhs1_cold_start(monkeypatch):
    _scene_cold(monkeypatch)
    body = _get().json()
    _assert_p(body, window_s=86400, limit=200)
    assert body["state"] == "unknown" and body["stale_reason"] == "never_seen"
    assert body["sessions"] == [] and body["complete"] is False
    assert body["open_session"] is None
    assert _get().content == (FIX / "01_cold_start_empty.json").read_bytes()


def test_lhs2_baseline_online_only(monkeypatch):
    _scene_baseline_online_only(monkeypatch)
    body = _get().json()
    _assert_p(body)
    assert body["state"] == "online"
    assert body["sessions"] == [] and body["open_session"] is None
    assert _get().content == (FIX / "02_baseline_online_only.json").read_bytes()


def test_lhs3_three_sessions_newest_first(monkeypatch):
    _scene_three(monkeypatch)
    body = _get().json()
    _assert_p(body)
    assert [row["seq"] for row in body["sessions"]] == [3, 2, 1]
    assert [row["duration_s"] for row in body["sessions"]] == [4.8, 50.0, 20.0]
    agg = _client().get(AGG, headers=H).json()["windows"]["24h"]["sessions"]
    assert body["summary"] == agg
    assert body["summary"] == {
        "complete": 3, "last_s": 4.8, "min_s": 4.8, "median_s": 20.0, "max_s": 50.0,
    }
    assert _get().content == (FIX / "03_three_sessions_newest_first.json").read_bytes()


def test_lhs4_limit_truncated(monkeypatch):
    _scene_three(monkeypatch)
    body = _get(params={"limit": 2}).json()
    _assert_p(body, limit=2)
    assert body["returned"] == 2 and body["truncated"] is True
    assert [row["seq"] for row in body["sessions"]] == [3, 2]
    assert body["summary"]["complete"] == 3
    assert body["total_sessions"] == 3
    assert _get(params={"limit": 2}).content == (FIX / "04_limit_truncated.json").read_bytes()


def test_lhs5_narrow_window(monkeypatch):
    _scene_three(monkeypatch)
    body = _get(params={"window_s": 100}).json()
    _assert_p(body, window_s=100)
    assert body["total_sessions"] == 1
    assert body["sessions"][0]["seq"] == 1
    assert body["sessions"][0]["ended_age_s"] == 55.2
    assert _get(params={"window_s": 100}).content == (FIX / "05_narrow_window.json").read_bytes()


def test_lhs6_open_session_in_progress(monkeypatch):
    _scene_open(monkeypatch)
    body = _get().json()
    _assert_p(body)
    assert body["state"] == "online"
    assert body["open_session"]["elapsed_s"] == 30.0
    assert body["total_sessions"] == 3
    assert all(row["ended_t"] < body["open_session"]["started_t"] for row in body["sessions"])
    assert _get().content == (FIX / "06_open_session_in_progress.json").read_bytes()


def test_lhs7_baseline_started_not_complete(monkeypatch):
    _scene_baseline_started(monkeypatch)
    body = _get().json()
    _assert_p(body)
    assert body["sessions"] == [] and body["total_sessions"] == 0
    assert body["open_session"] is None
    assert _get().content == (FIX / "07_baseline_started_not_complete.json").read_bytes()


def test_lhs8_api_gap_not_complete(monkeypatch):
    _scene_api_gap(monkeypatch)
    body = _get().json()
    _assert_p(body)
    assert body["sessions"] == [] and body["api_mqtt"]["disconnects_total"] == 1
    assert _get().content == (FIX / "08_api_gap_not_complete.json").read_bytes()


def test_lhs9_long_session_start_pruned_from_ring(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 91000.0, WALL - 91000.0)
    _up(clk)
    clk.set(MONO - 90990.0, WALL - 90990.0)
    _status(clk, "offline", retain=True, first=True)
    clk.set(MONO - 89980.0, WALL - 89980.0)
    _status(clk, "online")
    clk.set(MONO - 1000.0, WALL - 1000.0)
    _status(clk, "offline")
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    # Age the start flip out of the 24 h ring while the completed session stays.
    mc._st_link._prune(MONO)
    kinds = [k for _m, _w, k in mc._st_link.ring]
    assert "flip_online" not in kinds
    assert "flip_offline" in kinds
    body = _get().json()
    _assert_p(body)
    assert body["total_sessions"] == 1
    assert body["sessions"][0]["duration_s"] == 88980.0
    assert body["sessions"][0]["ended_age_s"] == 1000.0
    start_mono = MONO - 1000.0 - 88980.0
    assert body["sessions"][0]["started_t"] == round(WALL - (MONO - start_mono), 3)
    agg = _client().get(AGG, headers=H).json()
    assert agg["windows"]["24h"]["sessions"]["complete"] == 1
    assert body["summary"] == agg["windows"]["24h"]["sessions"]


def test_lhs10_inclusive_window_edge(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 200.0, WALL - 200.0)
    _up(clk)
    clk.set(MONO - 190.0, WALL - 190.0)
    _status(clk, "offline", retain=True, first=True)
    clk.set(MONO - 120.0, WALL - 120.0)
    _status(clk, "online")
    clk.set(MONO - 100.0, WALL - 100.0)
    _status(clk, "offline")
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    body = _get(params={"window_s": 100}).json()
    _assert_p(body, window_s=100)
    assert body["total_sessions"] == 1
    assert body["sessions"][0]["ended_age_s"] == 100.0

    clk2 = _boot(monkeypatch)
    clk2.set(MONO - 200.0, WALL - 200.0)
    _up(clk2)
    clk2.set(MONO - 190.0, WALL - 190.0)
    _status(clk2, "offline", retain=True, first=True)
    clk2.set(MONO - 120.001, WALL - 120.001)
    _status(clk2, "online")
    clk2.set(MONO - 100.001, WALL - 100.001)
    _status(clk2, "offline")
    clk2.set(MONO, WALL)
    _freeze(monkeypatch, clk2)
    body = _get(params={"window_s": 100}).json()
    assert body["total_sessions"] == 0
    assert body["sessions"] == []


def test_lhs11_unpruned_expired_sessions(monkeypatch):
    clk = _scene_three(monkeypatch)
    before = _tracker_state()
    assert len(mc._st_link.sessions) == 3
    clk.set(MONO + 90000.0, WALL + 90000.0)
    _freeze(monkeypatch, clk)
    body = _get().json()
    _assert_p(body)
    assert body["total_sessions"] == 0
    assert body["sessions"] == []
    after = _tracker_state()
    assert after["sessions"] == before["sessions"]
    assert after["ring"] == before["ring"]
    assert len(mc._st_link.sessions) == 3
    agg = _client().get(AGG, headers=H).json()
    assert agg["windows"]["24h"]["sessions"]["complete"] == 0
    assert len(mc._st_link.sessions) == 0


def test_lhs12_tie_break_later_inserted_first(monkeypatch):
    clk = _boot(monkeypatch)
    clk.set(MONO - 50.0, WALL - 50.0)
    _up(clk)
    mc._st_link.sessions.append((MONO - 10.0, 5.0))
    mc._st_link.sessions.append((MONO - 10.0, 7.0))
    mc._st_link.last_known_state = "offline"
    mc._st_link.first_status_wall = WALL - 50.0
    clk.set(MONO, WALL)
    _freeze(monkeypatch, clk)
    body = _get().json()
    _assert_p(body)
    assert body["total_sessions"] == 2
    assert [row["duration_s"] for row in body["sessions"]] == [7.0, 5.0]
    assert [row["seq"] for row in body["sessions"]] == [2, 1]


def test_lhs13_query_bounds(monkeypatch):
    _scene_three(monkeypatch)
    for q in ({"window_s": 59}, {"window_s": 86401}, {"limit": 0}, {"limit": 501}):
        r = _client().get(PATH, headers=H, params=q)
        assert r.status_code == 422, q
    assert _get(params={"window_s": 60}).status_code == 200
    assert _get(params={"window_s": 86400}).status_code == 200
    assert _get(params={"limit": 1}).status_code == 200
    assert _get(params={"limit": 500}).status_code == 200
    body = _get().json()
    assert body["window_s"] == 86400 and body["limit"] == 200
    # M7: out-of-range limit must 422, never clamp to 500
    r = _client().get(PATH, headers=H, params={"limit": 501})
    assert r.status_code == 422
    assert r.json().get("limit") != 500


def test_lhs14_non_integer_and_accepted_coercions(monkeypatch):
    _scene_cold(monkeypatch)
    for q in ({"window_s": "abc"}, {"window_s": "60.5"}, {"window_s": ""}, {"limit": "true"}):
        assert _client().get(PATH, headers=H, params=q).status_code == 422
    assert _get(params={"window_s": "060"}).json()["window_s"] == 60
    assert _get(params={"limit": "1.0"}).json()["limit"] == 1


def test_lhs15_stray_repeated_and_case(monkeypatch):
    _scene_three(monkeypatch)
    body = _get(params={"x": 1}).json()
    assert body["window_s"] == 86400 and body["limit"] == 200
    r = _client().get(PATH + "?limit=1&limit=3", headers=H)
    assert r.status_code == 200 and r.json()["limit"] == 3
    r = _client().get(PATH + "?window_s=60&window_s=120", headers=H)
    assert r.status_code == 200 and r.json()["window_s"] == 120
    body = _get(params={"Window_s": 60}).json()
    assert body["window_s"] == 86400


def test_lhs16_auth_and_error_order(monkeypatch):
    _scene_cold(monkeypatch)
    monkeypatch.delenv("MAGNETO_API_TOKEN", raising=False)
    r = _client().get(PATH, headers=H, params={"window_s": "abc"})
    assert r.status_code == 500
    assert r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    r = _client().get(PATH, params={"window_s": "abc"})
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    assert r.content == (FIX / "09_unauthorized_missing_header.json").read_bytes()
    r = _client().get(PATH, headers={"Authorization": "Bearer nope"})
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    assert r.content == (FIX / "10_unauthorized_invalid_token.json").read_bytes()
    r = _client().get(PATH, headers={"Authorization": "Bearer nope"}, params={"window_s": "abc"})
    assert r.status_code == 401


def test_lhs17_405_and_no_cache_control(monkeypatch):
    _scene_cold(monkeypatch)
    r = _get()
    assert r.headers.get("content-type", "").startswith("application/json")
    assert "cache-control" not in {k.lower() for k in r.headers}
    c = _client()
    for meth in ("post", "put", "patch", "delete", "head"):
        resp = getattr(c, meth)(PATH, headers=H)
        assert resp.status_code == 405, meth
        allow = resp.headers.get("allow", "")
        assert "GET" in allow


def test_lhs18_no_alias(monkeypatch):
    _scene_open(monkeypatch)
    body = asyncio.run(sls.get_sabretooth_link_sessions_snapshot(86400, 200))
    assert body["sessions"] is not mc._st_link.sessions
    assert body["sessions"] != list(mc._st_link.sessions)
    before_sessions = list(mc._st_link.sessions)
    before_next = _get().json()
    body["sessions"].clear()
    if before_next["sessions"]:
        body_again = asyncio.run(sls.get_sabretooth_link_sessions_snapshot(86400, 200))
        body_again["sessions"][0]["duration_s"] = 999.0
        body_again["summary"]["complete"] = 0
        if body_again["open_session"] is not None:
            body_again["open_session"]["elapsed_s"] = 0.0
    after_next = _get().json()
    assert list(mc._st_link.sessions) == before_sessions
    assert after_next == before_next
    live = asyncio.run(sls.get_sabretooth_link_sessions_snapshot(86400, 200))
    assert live["sessions"] is not mc._st_link.sessions
    assert len(live["sessions"]) == 3


def test_lhs19_sibling_invariance_and_stale_still_200(monkeypatch):
    _scene_three(monkeypatch)
    trans_before = _client().get(TRANS, headers=H).content
    status_before = _client().get(STATUS, headers=H)
    _get()
    trans_after = _client().get(TRANS, headers=H).content
    status_after = _client().get(STATUS, headers=H)
    assert trans_after == trans_before
    assert status_after.status_code == status_before.status_code
    assert status_after.content == status_before.content
    _scene_link_down_past_grace(monkeypatch)
    r = _get()
    assert r.status_code == 200
    body = r.json()
    _assert_p(body)
    assert body["state"] == "stale"
    assert body["stale_reason"] == "api_mqtt_link_down"
    assert body["total_sessions"] == 1


def test_lhs20_openapi_version_frozen_and_fixtures(monkeypatch):
    spec = _client().get("/openapi.json", headers=H).json()
    assert spec["info"]["version"] == api.app.version
    assert len(spec["paths"]) == 77
    paths = list(spec["paths"])
    assert paths[40] == PATH
    assert paths[39] == TRANS
    assert paths[41] == "/telemetry/leaves/age"
    assert list(spec["paths"][PATH]) == ["get"]
    q = {p["name"]: p for p in spec["paths"][PATH]["get"]["parameters"] if p.get("in") == "query"}
    assert q["window_s"]["schema"]["default"] == 86400
    assert q["window_s"]["schema"]["minimum"] == 60
    assert q["window_s"]["schema"]["maximum"] == 86400
    assert q["limit"]["schema"]["default"] == 200
    assert q["limit"]["schema"]["minimum"] == 1
    assert q["limit"]["schema"]["maximum"] == 500
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert ('version="' + api.app.version + '"') in main
    assert main.index('@app.get("/telemetry/sabretooth/link-health/transitions")') < main.index(
        '@app.get("/telemetry/sabretooth/link-health/sessions")') < main.index(
        '@app.get("/telemetry/leaves/age")')
    decorated = [
        r for r in api.app.routes
        if getattr(r, "methods", None) and (r.methods & {"GET", "POST", "PUT", "PATCH", "DELETE"})
    ]
    assert len(decorated) == 78
    assert hashlib.sha256(repr(mc.TOPICS).encode()).hexdigest() == TOPICS_SHA
    assert len(mc.TOPICS) == 51
    writes = sorted(
        r.path for r in api.app.routes if getattr(r, "methods", set()) & {"POST", "PUT", "PATCH", "DELETE"}
    )
    assert writes == ["/control/sabretooth/relays/{rid}"]
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "## v1.137 — GET /loadshed/dryrun/active (0.136.0)" in readme
    assert "## v1.140 — GET /telemetry/sabretooth/link-health/sessions (0.137.0)" in readme
    assert readme.index("## v1.137") < readme.index("## v1.140")
    assert 'version = "0.11.0"' in (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert len(FROZEN) == 171
    for rel, want in FROZEN.items():
        got = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
        assert got == want, rel
    src = (ROOT / "app/sabretooth_link_sessions.py").read_text(encoding="utf-8")
    for bad in (".publish(", ".subscribe(", "aiomqtt", "open(", "requests", "httpx", "ENABLE_RELAYS"):
        assert bad not in src, bad
    for rel in (
        "app/sabretooth_link_sessions.py",
        "app/main.py",
        "tests/test_link_health_sessions.py",
        "README.md",
    ):
        assert b"\r" not in (ROOT / rel).read_bytes()
    scenes = {
        "01_cold_start_empty.json": (_scene_cold, None, H),
        "02_baseline_online_only.json": (_scene_baseline_online_only, None, H),
        "03_three_sessions_newest_first.json": (_scene_three, None, H),
        "04_limit_truncated.json": (_scene_three, {"limit": 2}, H),
        "05_narrow_window.json": (_scene_three, {"window_s": 100}, H),
        "06_open_session_in_progress.json": (_scene_open, None, H),
        "07_baseline_started_not_complete.json": (_scene_baseline_started, None, H),
        "08_api_gap_not_complete.json": (_scene_api_gap, None, H),
        "09_unauthorized_missing_header.json": (_scene_cold, None, None),
        "10_unauthorized_invalid_token.json": (_scene_cold, None, {"Authorization": "Bearer nope"}),
    }
    for name, (setup, params, headers) in scenes.items():
        setup(monkeypatch)
        r = _client().get(PATH, headers=headers or {}, params=params)
        raw = (FIX / name).read_bytes()
        n, sha = FIXTURE_SHA[name]
        assert len(raw) == n
        assert hashlib.sha256(raw).hexdigest() == sha
        assert not raw.endswith(b"\n")
        assert b"\r" not in raw
        assert r.content == raw
        if r.status_code == 200:
            _assert_p(r.json())


def test_p_sweep_builder_edges():
    tz = LISBON
    empty = sls.build_link_health_sessions(
        (),
        open_start_mono=None,
        start_mono=MONO,
        start_wall=WALL,
        first_status_wall=None,
        disconnects_total=0,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=0.0,
        grace_s=0.0,
        state="unknown",
        stale_reason="never_seen",
        tz=tz,
        window_s=86400,
        limit=200,
    )
    _assert_p(empty)
    sessions = ((MONO - 280.0, 20.0), (MONO - 150.0, 50.0), (MONO - 55.25, 4.75))
    body = sls.build_link_health_sessions(
        sessions,
        open_start_mono=MONO - 30.0,
        start_mono=MONO - 100_000.0,
        start_wall=WALL - 100_000.0,
        first_status_wall=WALL - 390.0,
        disconnects_total=0,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=None,
        grace_s=0.0,
        state="online",
        stale_reason=None,
        tz=tz,
        window_s=86400,
        limit=200,
    )
    _assert_p(body)
    assert [row["duration_s"] for row in reversed(body["sessions"])] == [20.0, 50.0, 4.8]
    skewed = sls.build_link_health_sessions(
        ((MONO + 5.0, 1.0),),
        open_start_mono=MONO + 1.0,
        start_mono=MONO + 10.0,
        start_wall=WALL,
        first_status_wall=None,
        disconnects_total=0,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=None,
        grace_s=0.0,
        state="online",
        stale_reason=None,
        tz=None,
        window_s=86400,
        limit=200,
    )
    _assert_p(skewed)
    assert skewed["sessions"] == []
    assert skewed["open_session"]["elapsed_s"] == 0.0
    utc = sls.build_link_health_sessions(
        (),
        open_start_mono=None,
        start_mono=MONO,
        start_wall=WALL,
        first_status_wall=None,
        disconnects_total=0,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=0.0,
        grace_s=0.0,
        state="unknown",
        stale_reason="never_seen",
        tz=None,
        window_s=86400,
        limit=200,
    )
    assert utc["as_of"].endswith("+00:00")
    lisbon = sls.build_link_health_sessions(
        (),
        open_start_mono=None,
        start_mono=MONO,
        start_wall=WALL,
        first_status_wall=None,
        disconnects_total=0,
        now_mono=MONO,
        now_wall=WALL,
        link_down_for_s=0.0,
        grace_s=0.0,
        state="unknown",
        stale_reason="never_seen",
        tz=LISBON,
        window_s=86400,
        limit=200,
    )
    assert lisbon["as_of"] == datetime.fromtimestamp(WALL, LISBON).isoformat(timespec="seconds")


def test_p9_repeated_get_non_mutating(monkeypatch):
    _scene_three(monkeypatch)
    before = _tracker_state()
    for _ in range(3):
        _get()
        asyncio.run(sls.get_sabretooth_link_sessions_snapshot(86400, 200))
    assert _tracker_state() == before


def test_route_does_not_call_require_link_or_fresh():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    route = main[
        main.index("async def sabretooth_link_health_sessions"):
        main.index('\n@app.get("/telemetry/leaves/age")')
    ]
    assert "Depends(require_bearer_token)" in route
    assert "_require_link" not in route
    assert "_require_fresh" not in route
    header = main[
        main.index('@app.get("/telemetry/sabretooth/link-health/sessions")'):
        main.index("async def leaves_age")
    ]
    assert "window_s: int = Query(default=86400, ge=60, le=86400)" in header
    assert "limit: int = Query(default=200, ge=1, le=500)" in header
