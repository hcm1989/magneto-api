"""v0.98a worker path: real mqtt_worker over a local in-process fake broker (127.0.0.1).

Proof 4 of ZERO publish path: the broker counts every packet the API sends; after a full
replay that DID produce would-shed decisions, PUBLISH == 0 and no Last Will was set.
Never the Pi, never the live broker.
"""
from __future__ import annotations

import asyncio

import pytest

from app import mqtt_cache as mc
from fake_broker import FakeBroker
from ls_sim import KS, Sim, ls_events, states
from ls_traces import household_day

P = "qe/asteroid-m/"
POWER = P + "mystique/power_w"
STATUS = P + "sabretooth/status"
SENT = P + "sabretooth/sentinel/"


async def _until(pred, timeout=5.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not pred():
        if loop.time() > end:
            raise AssertionError("timeout waiting for worker")
        await asyncio.sleep(0.0005)


class Rig:
    def __init__(self, sim: Sim, broker: FakeBroker):
        self.s = sim
        self.b = broker

    async def sentinel(self, leaf, val, retain=False):
        await self.b.publish(SENT + leaf, val, retain=retain, store=True)
        await _until(lambda: getattr(mc, f"_last_sentinel_{leaf}") == val)

    async def status(self, val, retain=False):
        await self.b.publish(STATUS, val, retain=retain, store=True)
        await _until(lambda: mc._last_status == val and mc._device_seen_since_connect["sabretooth"])

    async def mode(self, manual, auto):
        await self.sentinel("manual", manual)
        await self.sentinel("auto", auto)

    async def power(self, w):
        t = self.s.t
        await self.b.publish(POWER, str(w))
        await _until(lambda: mc._live_at.get(POWER) == t)

    async def replay(self, samples, until=None, on_t=None):
        start = self.s.t
        end = start + (until if until is not None else samples[-1][0] + 1)
        evs = [(start + dt, 0, w) for dt, w in samples]
        k = 1
        while start + 5 * k <= end:
            evs.append((start + 5 * k, 1, None))
            k += 1
        evs.sort(key=lambda e: (e[0], e[1]))
        for t, kind, w in evs:
            self.s.t = t
            if on_t is not None:
                await on_t(self, t - start)
            if kind == 0:
                await self.power(w)
            else:
                await self.s.tick()
        self.s.t = end


async def _with_rig(monkeypatch, tmp_path, body):
    broker = FakeBroker()
    port = await broker.start()
    monkeypatch.setenv("MQTT_HOST", "127.0.0.1")
    monkeypatch.setenv("MQTT_PORT", str(port))
    monkeypatch.delenv("MQTT_USER", raising=False)
    monkeypatch.delenv("MQTT_PASSWORD", raising=False)
    sim = Sim(monkeypatch, tmp_path)
    stop = asyncio.Event()
    worker = asyncio.create_task(mc.mqtt_worker(stop))
    try:
        await asyncio.wait_for(broker.subscribed.wait(), 5)
        await _until(lambda: not mc._link_is_down())
        rig = Rig(sim, broker)
        # retained snapshot like a real Sabretooth (status + every Sentinel leaf)
        await rig.status("online", retain=True)
        for k in KS:
            await rig.sentinel(k, "OFF", retain=True)
        await rig.mode("OFF", "ON")
        await body(rig)
    finally:
        stop.set()
        await broker.drop_clients()
        await asyncio.wait_for(worker, 5)
        await broker.stop()
    return broker


def _assert_zero_publish(broker: FakeBroker):
    assert broker.counts, "API never connected"
    assert broker.total("PUBLISH") == 0, dict(broker.counts)
    assert broker.total("CONNECT") >= 1 and broker.total("SUBSCRIBE") >= 1
    assert not any(broker.will_flags.values()), "Last Will set (a will is a publish)"
    for topics in broker.subs.values():
        assert all(not t.endswith("/set") and "+" not in t and "#" not in t for t in topics)  # v1.27: relay/NN/state allowed


def test_full_day_replay_over_broker_zero_publish(monkeypatch, tmp_path):
    async def body(rig):
        await rig.replay(household_day(seed=3, peaks=True))

    broker = asyncio.run(_with_rig(monkeypatch, tmp_path, body))
    sh = [e for e in ls_events() if e["state"] == "would_shed"]
    rs = [e for e in ls_events() if e["state"] == "would_restore"]
    assert sh, "replay must exercise the would-shed path"
    assert len(rs) == len(sh)
    _assert_zero_publish(broker)


def test_worker_gates_manual_lwt_and_link(monkeypatch, tmp_path):
    async def body(rig):
        async def script(r, dt):
            if dt == 30:
                await r.mode("ON", "OFF")  # manual
            if dt == 60:
                await r.mode("OFF", "ON")
            if dt == 120:
                await r.status("offline")  # LWT
            if dt == 150:
                await r.status("online")

        await rig.replay([(2.0 * i, 3300.0) for i in range(100)], on_t=script)
        await rig.b.drop_clients()  # broker cut -> link down
        await _until(lambda: mc._link_is_down())
        await rig.s.idle(30)

    broker = asyncio.run(_with_rig(monkeypatch, tmp_path, body))
    st = states()
    assert st[0] == ("would_shed", "k3")
    assert ("held", "mode_manual") in st
    assert ("held", "sabretooth_offline") in st
    assert st[-1] == ("held", "link_down")
    # no restore ever happened while gated / after
    assert not any(s == "would_restore" for s, _ in st)
    _assert_zero_publish(broker)


def test_worker_uses_subscribe_only_client(monkeypatch, tmp_path):
    from app import mqtt_subscribe_only as so

    made = []

    class Spy(so.SubscribeOnlyClient):
        __slots__ = ()

        def __init__(self, **kw):
            made.append(sorted(kw))
            super().__init__(**kw)

    monkeypatch.setattr(mc, "SubscribeOnlyClient", Spy)

    async def body(rig):
        await rig.replay([(2.0 * i, 3300.0) for i in range(10)])

    broker = asyncio.run(_with_rig(monkeypatch, tmp_path, body))
    assert made and all("factory" in m and "allowed_topics" in m and "will" not in m for m in made)
    _assert_zero_publish(broker)
