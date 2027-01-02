"""v1.149 rule 2: regenerate closed-gate and boot trigger bodies from the engine.

Fails on main: tests/fixtures/v1149_loadshed_trigger_rows/ is absent.
Canonical no_table_clear_2.014 uses WALL0=1798580000.0, the v1.143 trigger
fixture clock. Desktop's copy uses that origin; the web copy is the same body
with as_of and started_at shifted by +1 s.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")

from v1149_trigger_rows import (
    BODY_NAMES,
    BOOT_ROW,
    GATE_CLOSED_ROW,
    compact,
    expected_rows,
    fixture_dir,
    generate_bodies,
    sha256sums_bytes,
)

FIX = fixture_dir()


def test_regenerate_bodies_expected_rows_and_manifest_byte_for_byte(monkeypatch, tmp_path):
    bodies = generate_bodies(monkeypatch, tmp_path)
    assert set(bodies) == set(BODY_NAMES)
    files = dict(bodies)
    files["expected-rows.json"] = compact(expected_rows())
    for name, raw in files.items():
        vendored = (FIX / name).read_bytes()
        assert vendored == raw, name
        assert not vendored.endswith(b"\n")
        assert b"\r" not in vendored
    sums = sha256sums_bytes(files)
    assert (FIX / "SHA256SUMS").read_bytes() == sums
    listed = {}
    for line in sums.decode("utf-8").splitlines():
        digest, name = line.split("  ", 1)
        listed[name] = digest
        assert hashlib.sha256((FIX / name).read_bytes()).hexdigest() == digest
    assert set(listed) == set(files)


def test_expected_rows_are_the_desktop_hold_strings():
    rows = json.loads((FIX / "expected-rows.json").read_text(encoding="utf-8"))
    assert rows["no_table_clear_2.014.json"]["Warn hold"] == GATE_CLOSED_ROW
    assert rows["no_table_clear_2.014.json"]["Clear hold"] == GATE_CLOSED_ROW
    for name in ("boot_clear_active.json", "boot_warn_active.json", "boot_warn_late.json"):
        assert rows[name]["Warn hold"] == BOOT_ROW
        assert rows[name]["Clear hold"] == BOOT_ROW
    closed = json.loads((FIX / "no_table_clear_2.014.json").read_text(encoding="utf-8"))
    assert closed["gate"] == "no_table"
    assert closed["clear_run"]["active"] is True
    assert closed["clear_run"]["held_s"] == 2.014
    assert closed["as_of"] == 1798580002.015
    assert closed["clear_run"]["started_at"] == 1798580000.0
    boot = json.loads((FIX / "boot_warn_late.json").read_text(encoding="utf-8"))
    assert boot["gate"] == "boot"
    assert boot["warn_run"]["active"] is True
    assert boot["raised"] is True
