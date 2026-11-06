"""v1.57 — close Sabretooth offline→online across a silent baseline (paper r3).

T1–T3 and T9 assert the head result, so they fail on main 40be7be2.
T4–T8 and T10 are guards and pass on both. In-process cache only: no network.
"""
from __future__ import annotations

import asyncio
import os
import time

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "0")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from app import mqtt_cache as mc

# Shorter than the 0.12 s wait below, and longer than a scheduling hiccup.
_DEBOUNCE_S = 0.05
_WAIT_S = 0.12


@pytest.fixture(autouse=True)
def _fast_debounce():
    prev = mc.DEVICE_DEBOUNCE_S
    mc.DEVICE_DEBOUNCE_S = _DEBOUNCE_S
    mc.reset_for_tests()
    yield
    mc.DEVICE_DEBOUNCE_S = prev
    mc.reset_for_tests()


def rows(key: str = "sabretooth"):
    return [(e["key"], e["state"]) for e in mc.events_list_for_tests() if e["key"] == key]


async def live(key: str, value: str) -> None:
    mc._note_device_status(key, value, live=True)
    await asyncio.sleep(_WAIT_S)  # > DEVICE_DEBOUNCE_S


def _show(tag: str, got, note: str) -> None:
    print(f"{tag}: {got}  # {note}")


def _assert_close_t(t_before: float, t_after: float) -> None:
    """Close row: no dur_s, t = max(time.time() inside the call, newest offline t + 1)."""
    evs = [e for e in mc.events_list_for_tests() if e["key"] == "sabretooth"]
    off = next(e for e in reversed(evs) if e["state"] == "offline")
    on = evs[-1]
    assert on["state"] == "online"
    assert set(on) == {"t", "key", "state"}
    off_t = float(off["t"])
    got_t = float(on["t"])
    lo = max(t_before, off_t + 1)
    hi = max(t_after, off_t + 1)
    assert lo - 1e-6 <= got_t <= hi + 1e-6
    assert got_t + 1e-9 >= off_t + 1
    assert got_t + 1e-9 >= t_before


def test_t1_reconnect_retained_online_after_offline():
    async def body() -> None:
        mc.reset_for_tests()
        mc._mark_link_up()
        mc._note_device_status("sabretooth", "online", live=False)
        await live("sabretooth", "offline")
        mc._mark_link_down()
        mc._mark_link_up()
        t_before = time.time()
        mc._note_device_status("sabretooth", "online", live=False)
        t_after = time.time()
        got = rows()
        _show("T1", got, "expect fail on main: [offline] only")
        assert got == [("sabretooth", "offline"), ("sabretooth", "online")]
        _assert_close_t(t_before, t_after)

    asyncio.run(body())


def test_t2_reconnect_first_retain0_online():
    async def body() -> None:
        mc.reset_for_tests()
        mc._mark_link_up()
        mc._note_device_status("sabretooth", "online", live=False)
        await live("sabretooth", "offline")
        mc._mark_link_down()
        mc._mark_link_up()
        t_before = time.time()
        mc._note_device_status("sabretooth", "online", live=True)
        t_after = time.time()
        await asyncio.sleep(_WAIT_S)
        got = rows()
        _show("T2", got, "expect fail on main: [offline] only")
        assert got == [("sabretooth", "offline"), ("sabretooth", "online")]
        _assert_close_t(t_before, t_after)

    asyncio.run(body())


def test_t3_restart_restore_retained_online():
    async def body() -> None:
        mc.reset_for_tests()
        mc._mark_link_up()
        mc._note_device_status("sabretooth", "online", live=False)
        await live("sabretooth", "offline")
        payload = mc.build_state_payload()
        mc.reset_for_tests()
        mc.apply_state_payload(payload)
        mc._mark_link_up()
        t_before = time.time()
        mc._note_device_status("sabretooth", "online", live=False)
        t_after = time.time()
        got = rows()
        _show("T3", got, "expect fail on main: [offline] only")
        assert got == [("sabretooth", "offline"), ("sabretooth", "online")]
        _assert_close_t(t_before, t_after)
        assert mc._device_baseline["sabretooth"] == "online"

    asyncio.run(body())


def test_t4_empty_boot_retained_online():
    mc.reset_for_tests()
    mc._mark_link_up()
    mc._note_device_status("sabretooth", "online", live=False)
    got = rows()
    _show("T4", got, "guard: []")
    assert got == []


def test_t5_restore_online_retained_online():
    mc.reset_for_tests()
    mc.apply_state_payload({"events": [{"t": 1.0, "key": "sabretooth", "state": "online"}]})
    mc._mark_link_up()
    mc._note_device_status("sabretooth", "online", live=False)
    got = rows()
    _show("T5", got, "guard: [online] only")
    assert got == [("sabretooth", "online")]


def test_t6_apocalypse_reconnect_retained_online():
    async def body() -> None:
        mc.reset_for_tests()
        mc._mark_link_up()
        mc._note_device_status("apocalypse", "online", live=False)
        await live("apocalypse", "offline")
        mc._mark_link_down()
        mc._mark_link_up()
        mc._note_device_status("apocalypse", "online", live=False)
        got = rows("apocalypse")
        _show("T6", got, "guard: [offline] only")
        assert got == [("apocalypse", "offline")]

    asyncio.run(body())


def test_t7_restore_closed_silent_online_then_live_off_on():
    async def body() -> None:
        mc.reset_for_tests()
        mc.apply_state_payload(
            {
                "events": [
                    {"t": 1.0, "key": "sabretooth", "state": "offline"},
                    {"t": 2.0, "key": "sabretooth", "state": "online"},
                ]
            }
        )
        mc._mark_link_up()
        mc._note_device_status("sabretooth", "online", live=False)  # silent
        await live("sabretooth", "offline")
        await live("sabretooth", "online")
        after = [e["state"] for e in mc.events_list_for_tests() if e["key"] == "sabretooth"]
        new_n = len(after) - 2
        _show("T7", after, f"new_rows={new_n} (head wants exactly 2 new)")
        assert after == ["offline", "online", "offline", "online"]
        assert new_n == 2

    asyncio.run(body())


def test_t8_restore_online_retained_offline():
    mc.reset_for_tests()
    mc.apply_state_payload({"events": [{"t": 1.0, "key": "sabretooth", "state": "online"}]})
    mc._mark_link_up()
    mc._note_device_status("sabretooth", "offline", live=False)
    got = rows()
    _show("T8", got, "guard: [online] only")
    assert got == [("sabretooth", "online")]


def test_t9_restore_online_silent_offline_live_online():
    async def body() -> None:
        mc.reset_for_tests()
        mc.apply_state_payload({"events": [{"t": 1.0, "key": "sabretooth", "state": "online"}]})
        mc._mark_link_up()
        seeded = mc._event_last_state.get("sabretooth")
        mc._note_device_status("sabretooth", "offline", live=False)  # silent, C1 no emit
        after_silent = mc._event_last_state.get("sabretooth")
        await live("sabretooth", "online")
        got = rows()
        _show("T9", got, "fail on main (extra online); head [online] only via seed+dedupe")
        assert got == [("sabretooth", "online")]
        # Seed survives the silent offline; _append_event then dedupes the live online.
        assert seeded == "online"
        assert after_silent == "online"

    asyncio.run(body())


def test_t10_apocalypse_restore_online_silent_offline_live_online():
    async def body() -> None:
        mc.reset_for_tests()
        mc.apply_state_payload({"events": [{"t": 1.0, "key": "apocalypse", "state": "online"}]})
        mc._mark_link_up()
        seeded = mc._event_last_state.get("apocalypse")
        mc._note_device_status("apocalypse", "offline", live=False)  # silent, no close
        silent_rows = rows("apocalypse")
        await live("apocalypse", "online")
        got = rows("apocalypse")
        _show("T10", got, "guard both: [online, online]")
        assert got == [("apocalypse", "online"), ("apocalypse", "online")]
        assert seeded is None  # history-only continue: no restore seed
        assert silent_rows == [("apocalypse", "online")]

    asyncio.run(body())
