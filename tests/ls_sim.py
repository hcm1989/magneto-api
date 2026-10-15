"""v0.98a test driver. Uses only surfaces that exist on main (env, mc._clock, mc.time,
mc.EVENTS_TICK_S, mc.events_worker, mc.inject_live_for_tests, the cache globals the
worker writes, /events and routes), so on main the tests import fine and fail on
behaviour (no 'loadshed' events, 404 route) — never on ImportError.
"""
from __future__ import annotations

import asyncio
import json
import os
import time as _time
import types

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.pop("MAGNETO_STATE_PATH", None)

from app import mqtt_cache as mc  # noqa: E402

AUTH = {"Authorization": f"Bearer {os.environ['MAGNETO_API_TOKEN']}"}
KS = ("k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9")
WALL0 = 1792000000.0  # 2026-10-14 (any fixed epoch; DST tests override)


def table(entries, version=1) -> str:
    return json.dumps({"version": version, "entries": entries})


def entry(slot, k, order, min_off=0, min_on=0, never=False):
    return {"slot": slot, "k": k, "label": f"load{slot}", "shed_order": order,
            "min_off_s": min_off, "min_on_s": min_on, "never_shed": never}


DEFAULT_TABLE = [entry(1, "k3", 1), entry(2, "k5", 2), entry(3, "k7", 3)]


class Sim:
    """Deterministic: mono clock `t`, wall = WALL0 + t + wall_offset."""

    def __init__(self, monkeypatch, tmp_path, *, entries=DEFAULT_TABLE, mode="dryrun",
                 raw_table=None, wall0=WALL0):
        self.t = 1000.0
        self.wall0 = wall0
        self.wall_offset = 0.0
        monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "0")
        monkeypatch.delenv("MAGNETO_POWER_STALE_TTL_S", raising=False)
        monkeypatch.setenv("MAGNETO_STALE_TTL_S", "30")
        if mode is None:
            monkeypatch.delenv("MAGNETO_LOADSHED", raising=False)
        else:
            monkeypatch.setenv("MAGNETO_LOADSHED", mode)
        p = tmp_path / "loadshed.json"
        if raw_table is not None:
            p.write_text(raw_table)
        elif entries is not None:
            p.write_text(table(entries))
        monkeypatch.setenv("MAGNETO_LOADSHED_TABLE", str(p))
        monkeypatch.setattr(mc, "_clock", lambda: self.t)
        fake_time = types.SimpleNamespace(
            time=lambda: self.wall0 + (self.t - 1000.0) + self.wall_offset,
            monotonic=_time.monotonic,
            sleep=_time.sleep,
        )
        monkeypatch.setattr(mc, "time", fake_time)
        monkeypatch.setattr(mc, "EVENTS_TICK_S", 0)
        mc.reset_for_tests()
        mc._link_down_since = None  # link up

    # --- inputs (same globals mqtt_worker writes) ---
    def sabre(self, status="online", mode="auto", ks="OFF"):
        mc._last_status = status
        mc._device_seen_since_connect["sabretooth"] = status is not None
        manual, auto = {"auto": ("OFF", "ON"), "manual": ("ON", "OFF"),
                        "both_on": ("ON", "ON"), "both_off": ("OFF", "OFF"),
                        None: (None, None)}[mode]
        mc._last_sentinel_manual = manual
        mc._last_sentinel_auto = auto
        for k in KS:
            setattr(mc, f"_last_sentinel_{k}", ks)

    def link(self, up: bool):
        mc._link_down_since = None if up else self.t

    async def tick(self):
        stop = asyncio.Event()
        task = asyncio.create_task(mc.events_worker(stop))
        await asyncio.sleep(0)
        stop.set()
        await task

    async def feed(self, samples, *, until=None, tick_every=5.0, va=None, on_t=None):
        """Replay samples [(dt, w)] relative to now; tick every 5 s; ticks after samples."""
        start = self.t
        end = start + (until if until is not None else (samples[-1][0] + 1 if samples else 0))
        evs = [(start + dt, 0, w) for dt, w in samples]
        k = 1
        while start + k * tick_every <= end + 1e-9:
            evs.append((start + k * tick_every, 1, None))
            k += 1
        evs.sort(key=lambda e: (e[0], e[1]))
        for t, kind, w in evs:
            self.t = t
            if on_t is not None:
                on_t(self, t - start)
            if kind == 0:  # sample
                mc.inject_live_for_tests("power_w", str(w))
                if va is not None:
                    mc.inject_live_for_tests("voltage_v", str(va[0]))
                    mc.inject_live_for_tests("current_a", str(va[1]))
            else:  # tick
                await self.tick()
        self.t = end

    async def idle(self, seconds, tick_every=5.0, on_t=None):
        await self.feed([], until=seconds, tick_every=tick_every, on_t=on_t)


def ls_events():
    return [e for e in mc.events_list_for_tests() if e.get("key") == "loadshed"]


def states(evs=None):
    return [(e["state"], e.get("k") or e.get("reason")) for e in (ls_events() if evs is None else evs)]


def flat(spec, t0=0.0, step=2.0):
    from ls_traces import blocks
    return blocks(spec, step=step, t0=t0)
