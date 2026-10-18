from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "check_served_version.py"
# v0.89 bumped FastAPI to 0.89.0 and left three tests on 0.85.0.
MISMATCH_REV = "78981e2"


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )


def test_working_tree_pins_match() -> None:
    proc = _run()
    assert proc.returncode == 0, proc.stderr
    assert "0.106.0" in proc.stdout


def test_v089_leftover_pins_fail() -> None:
    proc = _run("--rev", MISMATCH_REV)
    assert proc.returncode == 1
    assert "0.89.0" in proc.stderr
    assert "0.85.0" in proc.stderr
    assert "tests/test_bill_check.py" in proc.stderr
    assert "tests/test_energy_hours.py" in proc.stderr
    assert "tests/test_ingest_health.py" in proc.stderr
