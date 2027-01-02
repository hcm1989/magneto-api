"""v1.149 rule 5: one AST lock test over every app getter that takes mc._lock.

The first test is the AST check: each getter takes the lock once, has zero
awaits inside it, and has no nested lock. Mutants (nested lock, await inside)
are killed by that checker. Mutant pytest runs use -x and shell timeout 15.
Existing per-slice concurrency smokes stay under asyncio.wait_for(..., timeout=5.0).
"""
from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "app"

# Every app module outside mqtt_cache.py that takes mc._lock, with its getter.
GETTERS = {
    "dht_history.py": "get_dht_history_snapshot",
    "energy_hours_cost.py": "get_energy_hours_cost_snapshot",
    "energy_pending.py": "get_energy_pending_snapshot",
    "energy_snapshot.py": "get_mystique_energy_snapshot",
    "loadshed_active.py": "get_loadshed_active_snapshot",
    "loadshed_dryrun_table.py": "get_loadshed_dryrun_table",
    "loadshed_trigger.py": "get_loadshed_trigger_snapshot",
    "mystique_continuity_gaps.py": "get_mystique_continuity_gaps_snapshot",
    "sabretooth_dht_continuity.py": "get_sabretooth_dht_continuity_snapshot",
    "sabretooth_link_sessions.py": "get_sabretooth_link_sessions_snapshot",
    "sabretooth_link_transitions.py": "get_sabretooth_link_transitions_snapshot",
}


def _lock_modules():
    found = []
    for path in sorted(APP.glob("*.py")):
        if path.name == "mqtt_cache.py":
            continue
        src = path.read_text(encoding="utf-8")
        if "async with mc._lock" in src:
            found.append(path.name)
    return found


def check_getter_lock(src: str, getter: str) -> None:
    tree = ast.parse(src)
    snap = next(
        n for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef) and n.name == getter
    )
    withs = [n for n in ast.walk(snap) if isinstance(n, ast.AsyncWith)]
    assert len(withs) == 1, getter
    inner = withs[0]
    lock_src = ast.dump(inner.items[0].context_expr)
    assert "_lock" in lock_src, getter
    awaits = [n for n in ast.walk(inner) if isinstance(n, ast.Await)]
    assert awaits == [], getter
    nested = [n for n in ast.walk(inner) if isinstance(n, ast.AsyncWith) and n is not inner]
    assert nested == [], getter


def _mutate_nested_lock(src: str, getter: str) -> str:
    needle = "async with mc._lock:"
    idx = src.index(f"async def {getter}")
    lock_at = src.index(needle, idx)
    insert_at = src.index("\n", lock_at) + 1
    mutant = src[:insert_at] + "        async with mc._lock:\n            pass\n" + src[insert_at:]
    return mutant


def _mutate_await_inside(src: str, getter: str) -> str:
    needle = "async with mc._lock:"
    idx = src.index(f"async def {getter}")
    lock_at = src.index(needle, idx)
    insert_at = src.index("\n", lock_at) + 1
    mutant = src[:insert_at] + "        await mc._lock.acquire()\n" + src[insert_at:]
    return mutant


# AST single-lock / zero-await / no nested lock MUST be the first test in this file.
def test_every_mc_lock_getter_once_no_await_no_nested():
    found = _lock_modules()
    assert found == sorted(GETTERS), found
    assert len(found) == 11
    for name, getter in GETTERS.items():
        src = (APP / name).read_text(encoding="utf-8")
        check_getter_lock(src, getter)


SMOKE_FILES = (
    "tests/test_dht_history.py",
    "tests/test_mystique_continuity_gaps.py",
    "tests/test_sabretooth_link_transitions.py",
)


def _is_smoke_call(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "_smoke"
        and node.args == []
        and node.keywords == []
    )


def check_smoke_wait_for(src: str) -> None:
    """The lock smoke must be the first arg of asyncio.wait_for(..., timeout<=5.0)."""
    tree = ast.parse(src)
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Attribute) and func.attr == "wait_for"):
            continue
        if not node.args or not _is_smoke_call(node.args[0]):
            continue
        timeout = None
        for kw in node.keywords:
            if kw.arg == "timeout":
                timeout = kw.value
        assert timeout is not None, "smoke wait_for needs a timeout keyword"
        assert isinstance(timeout, ast.Constant), "timeout must be a numeric literal"
        assert isinstance(timeout.value, (int, float)) and not isinstance(timeout.value, bool)
        assert timeout.value <= 5.0, timeout.value
        found.append(node)
    assert found, "no asyncio.wait_for(_smoke(), timeout=...) call"


def test_previously_unbounded_smokes_use_wait_for_5s():
    # Paper rule 5: these three slice files had no 5 s wait_for around the lock smoke.
    # An unrelated timeout=5.0 elsewhere in the file must not satisfy this check.
    for rel in SMOKE_FILES:
        src = (ROOT / rel).read_text(encoding="utf-8")
        check_smoke_wait_for(src)


def _dht_history_src() -> str:
    return (ROOT / "tests/test_dht_history.py").read_text(encoding="utf-8")


def test_dht_history_unwrapped_smoke_mutant_is_killed():
    src = _dht_history_src()
    needle = "asyncio.run(asyncio.wait_for(_smoke(), timeout=5.0))"
    assert needle in src
    mutant = src.replace(needle, "asyncio.run(_smoke())", 1)
    try:
        check_smoke_wait_for(mutant)
    except AssertionError:
        return
    raise AssertionError("unwrapped dht_history smoke mutant was not killed")


def test_dht_history_timeout_500_mutant_is_killed():
    src = _dht_history_src()
    needle = "asyncio.wait_for(_smoke(), timeout=5.0)"
    assert needle in src
    mutant = src.replace(needle, "asyncio.wait_for(_smoke(), timeout=500.0)", 1)
    try:
        check_smoke_wait_for(mutant)
    except AssertionError:
        return
    raise AssertionError("dht_history timeout=500.0 smoke mutant was not killed")


def test_nested_lock_mutant_is_killed():
    src = (APP / "loadshed_trigger.py").read_text(encoding="utf-8")
    mutant = _mutate_nested_lock(src, "get_loadshed_trigger_snapshot")
    try:
        check_getter_lock(mutant, "get_loadshed_trigger_snapshot")
    except AssertionError:
        return
    raise AssertionError("nested-lock mutant was not killed")


def test_await_inside_mutant_is_killed():
    src = (APP / "loadshed_trigger.py").read_text(encoding="utf-8")
    mutant = _mutate_await_inside(src, "get_loadshed_trigger_snapshot")
    try:
        check_getter_lock(mutant, "get_loadshed_trigger_snapshot")
    except AssertionError:
        return
    raise AssertionError("await-inside mutant was not killed")
