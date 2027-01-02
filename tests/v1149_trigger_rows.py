"""v1.149 rule 2: engine-generated closed-gate and boot trigger bodies.

Deterministic fake clock. WALL0 matches tests/test_loadshed_trigger.py.
Bodies are compact JSON (separators=(",", ":")), UTF-8, no trailing newline,
the same recording form as tests/fixtures/v1143_loadshed_dryrun_trigger/.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")

from fastapi.testclient import TestClient

from app import main as api
from ls_sim import AUTH, Sim, entry

WALL0 = 1798580000.0
NOW = 1000.0
TABLE2 = [entry(1, "k3", 1), entry(2, "k5", 2)]
PATH = "/loadshed/dryrun/trigger"
TOKEN = "ci-dummy-token-not-a-secret"
H = {"Authorization": f"Bearer {TOKEN}"}

# Exact rendered Warn hold / Clear hold row text from desktop
# src/loadshed-dryrun-trigger.js (GATE_CLOSED_ROW / BOOT_ROW).
SEP = " \u00b7 "
GATE_CLOSED_ROW = "no hold progress" + SEP + "holds are reset on every 5 s check while this gate is closed"
BOOT_ROW = "no hold progress" + SEP + "holds are not evaluated until the first check"

BODY_NAMES = (
    "no_table_clear_2.014.json",
    "boot_clear_active.json",
    "boot_warn_active.json",
    "boot_warn_late.json",
)


def compact(body: dict) -> bytes:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _get_bytes() -> bytes:
    r = TestClient(api.app).get(PATH, headers=H)
    assert r.status_code == 200, r.status_code
    return r.content


def _sim(monkeypatch, tmp_path, *, entries):
    s = Sim(monkeypatch, tmp_path, entries=entries, mode="dryrun", wall0=WALL0)
    s.sabre()
    s.t = NOW
    return s


def _refresh():
    _get_bytes()


def scene_no_table_clear_2_014(monkeypatch, tmp_path):
    """Closed gate no_table, clear run still active because no tick followed the samples.

    Canonical clock: WALL0=1798580000.0, the same origin as the v1.143 trigger
    fixtures. Desktop no_table_clear_2.014.json uses that origin; the web copy
    is the same body shifted by +1 s on as_of and started_at.
    """
    s = _sim(monkeypatch, tmp_path, entries=None)
    _refresh()
    asyncio.run(s.tick())
    s.t = NOW + 0.0
    from app import mqtt_cache as mc

    mc.inject_live_for_tests("power_w", "240")
    s.t = NOW + 2.014
    mc.inject_live_for_tests("power_w", "240")
    s.t = NOW + 2.015
    return s


def scene_boot_clear_active(monkeypatch, tmp_path):
    s = _sim(monkeypatch, tmp_path, entries=TABLE2)
    _refresh()
    from app import mqtt_cache as mc

    s.t = NOW + 1.0
    mc.inject_live_for_tests("power_w", "240")
    s.t = NOW + 5.0
    mc.inject_live_for_tests("power_w", "240")
    s.t = NOW + 5.001
    return s


def scene_boot_warn_active(monkeypatch, tmp_path):
    s = _sim(monkeypatch, tmp_path, entries=TABLE2)
    _refresh()
    from app import mqtt_cache as mc

    s.t = NOW + 1.0
    mc.inject_live_for_tests("power_w", "3230")
    s.t = NOW + 5.0
    mc.inject_live_for_tests("power_w", "3230")
    s.t = NOW + 5.001
    return s


def scene_boot_warn_late(monkeypatch, tmp_path):
    s = _sim(monkeypatch, tmp_path, entries=TABLE2)
    _refresh()
    from app import mqtt_cache as mc

    s.t = NOW + 1.0
    mc.inject_live_for_tests("power_w", "3230")
    s.t = NOW + 5.0
    mc.inject_live_for_tests("power_w", "3230")
    s.t = NOW + 9.0
    mc.inject_live_for_tests("power_w", "3260")
    s.t = NOW + 11.0
    mc.inject_live_for_tests("power_w", "3260")
    s.t = NOW + 11.001
    return s


SCENES = {
    "no_table_clear_2.014.json": scene_no_table_clear_2_014,
    "boot_clear_active.json": scene_boot_clear_active,
    "boot_warn_active.json": scene_boot_warn_active,
    "boot_warn_late.json": scene_boot_warn_late,
}


def generate_bodies(monkeypatch, tmp_path) -> dict[str, bytes]:
    out = {}
    for name, scene in SCENES.items():
        scene(monkeypatch, tmp_path)
        raw = _get_bytes()
        body = json.loads(raw)
        out[name] = compact(body)
        # Live TestClient bytes must already be compact with no trailing newline.
        if raw != out[name]:
            raise AssertionError(f"{name}: TestClient bytes are not compact JSON")
    return out


def expected_rows() -> dict:
    rows = {}
    for name in BODY_NAMES:
        if name.startswith("boot_"):
            text = BOOT_ROW
        else:
            text = GATE_CLOSED_ROW
        rows[name] = {"Warn hold": text, "Clear hold": text}
    return rows


def sha256sums_bytes(files: dict[str, bytes]) -> bytes:
    import hashlib

    lines = []
    for name in sorted(files):
        digest = hashlib.sha256(files[name]).hexdigest()
        lines.append(f"{digest}  {name}")
    return ("\n".join(lines) + "\n").encode("utf-8")


def fixture_dir() -> Path:
    return Path(__file__).resolve().parent / "fixtures" / "v1149_loadshed_trigger_rows"
