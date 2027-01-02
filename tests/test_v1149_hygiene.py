"""v1.149 rule 6: added-line hygiene checker.

Fails on main: tools/check_added_hygiene.py is absent.
A planted bad line must fail; a clean added line must pass.
LAN prefixes and the legacy project name are built from parts.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "tools" / "check_added_hygiene.py"


def _load():
    spec = importlib.util.spec_from_file_location("check_added_hygiene", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_planted_bad_lines_fail_and_clean_line_passes():
    h = _load()
    lan = "192." + "168." + "1.20"
    legacy = "Home" + " " + "Assistant"
    planted = [
        "ok line with loopback 127.0.0.1",
        "has CR\r here",
        f"lan host {lan}",
        f"old name {legacy}",
        "-----" + "BEGIN " + "PRIVATE KEY" + "-----",
    ]
    assert h.check_added_line(planted[0]) == []
    assert "CR" in h.check_added_line(planted[1])
    assert "rfc1918" in h.check_added_line(planted[2])
    assert "legacy-name" in h.check_added_line(planted[3])
    assert "secret" in h.check_added_line(planted[4])
    diff = (
        "diff --git a/x b/x\n"
        "--- a/x\n"
        "+++ b/x\n"
        "@@ -0,0 +1 @@\n"
        f"+lan host {lan}\n"
    )
    findings = h.check_diff(diff)
    assert findings, findings
