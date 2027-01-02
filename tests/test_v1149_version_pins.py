"""v1.149 rule 4: live API version compares go through app.version.

Fails on main: 39 test files still pin the served version as a quoted literal.
Historical README section headers may keep the version that shipped with that
section. pyproject.toml stays 0.11.0.
"""
from __future__ import annotations

import os
import re
from pathlib import Path

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")

from app import main as api

ROOT = Path(__file__).resolve().parents[1]
TESTS = ROOT / "tests"
README_HEADER = re.compile(r"## v1\.\d+")


def test_live_version_compares_use_app_version():
    current = api.app.version
    quoted = re.compile(r"""['"]""" + re.escape(current) + r"""['"]""")
    leftover = []
    for path in sorted(TESTS.glob("test_*.py")):
        if path.name == "test_v1149_version_pins.py":
            continue
        for i, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not quoted.search(line) and f'version="{current}"' not in line:
                continue
            if README_HEADER.search(line) and "readme" in line.lower():
                continue
            leftover.append(f"{path.name}:{i}:{line.strip()}")
    assert leftover == [], leftover
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert f'version="{api.app.version}"' in main
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.11.0"' in pyproject
