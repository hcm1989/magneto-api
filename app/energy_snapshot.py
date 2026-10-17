"""v1.19: GET /telemetry/mystique/energy/snapshot — /energy/today + /energy/hours + /energy/days in one read.

Read-only, no I/O, no new state. energy_wh is read ONCE under the cache lock and gated ONCE in the single
routes' order (app/main.py /energy/today, /energy/hours, /energy/days): never seen -> 503 "no energy_wh yet"
-> link 504 -> TTL / restored / retained 504. Then the three existing builders run on that same value.

Per part exactly one of: parts[part] = the route's 200 body; unavailable[part] = the route's exact 503
detail; part in link_down (the route's link 504); stale[part] = the route's exact TTL 504 detail.
"""
from __future__ import annotations

import time

from app import mqtt_cache as mc

PARTS: tuple[str, ...] = ("today", "hours", "days")
WAITING = {"today": "no energy today yet", "hours": "no energy hours yet", "days": "no energy days yet"}


async def get_mystique_energy_snapshot(days: int) -> dict[str, object]:
    from app import energy_days as edays
    from app import energy_hours as eh
    from app import energy_today as et

    async with mc._lock:
        value = mc._last_energy_wh
        gate_503 = gate_link = gate_stale = None
        if value is None:
            gate_503 = "no energy_wh yet"
        else:
            gate_link = mc.link_detail("energy_wh")
            if gate_link is None:
                gate_stale = mc.fresh_detail("energy_wh", mc.ENERGY_TOPIC)
        grace = mc.link_grace_s()
        down = mc.link_down_for_s()
    parts: dict[str, object] = {p: None for p in PARTS}
    unavailable: dict[str, str] = {}
    stale: dict[str, str] = {}
    link_down: list[str] = []
    if gate_503 is not None:
        unavailable = {p: gate_503 for p in PARTS}
    elif gate_link is not None:
        link_down = list(PARTS)
    elif gate_stale is not None:
        stale = {p: gate_stale for p in PARTS}
    else:
        bodies = {
            "today": et.snapshot_today(value),
            "hours": eh.snapshot_hours(value),
            "days": edays.snapshot_days(value, days),
        }
        for p in PARTS:
            if bodies[p] is None:
                unavailable[p] = WAITING[p]
            else:
                parts[p] = bodies[p]
    return {
        "parts": parts,
        "unavailable": unavailable,
        "stale": stale,
        "link_down": link_down,
        "mqtt_down_for_s": None if grace <= 0 or down is None else round(down),
        "days": days,
        "as_of_t": time.time(),
    }
