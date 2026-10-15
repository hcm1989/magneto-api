"""v0.98a: minimal in-process MQTT 3.1.1 broker for tests (127.0.0.1 only; stdlib only).

Why not mosquitto: CI has no broker binary and installing one adds an apt dependency;
the box only has the mosquitto clients. This broker also COUNTS every packet type each
client sends (keyed by client id), which is exactly what the no-publish proof needs.
Supports CONNECT/CONNACK, SUBSCRIBE/SUBACK (exact topics), PUBLISH to clients (QoS 0,
optional retain + retained store), PUBACK/PINGREQ/DISCONNECT. Never reaches a real broker.
"""
from __future__ import annotations

import asyncio
from collections import Counter

PKT = {1: "CONNECT", 3: "PUBLISH", 4: "PUBACK", 8: "SUBSCRIBE", 10: "UNSUBSCRIBE",
       12: "PINGREQ", 14: "DISCONNECT"}


def _varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n:
            b |= 0x80
        out.append(b)
        if not n:
            return bytes(out)


def _str(b: bytes, i: int) -> tuple[str, int]:
    ln = int.from_bytes(b[i:i + 2], "big")
    return b[i + 2:i + 2 + ln].decode("utf-8"), i + 2 + ln


class FakeBroker:
    def __init__(self) -> None:
        self.server: asyncio.base_events.Server | None = None
        self.port = 0
        self.counts: dict[str, Counter] = {}
        self.will_flags: dict[str, bool] = {}
        self.subs: dict[str, set[str]] = {}
        self.writers: dict[str, asyncio.StreamWriter] = {}
        self.retained: dict[str, bytes] = {}
        self.subscribed = asyncio.Event()

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        await self.drop_clients()
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    async def drop_clients(self) -> None:
        for w in list(self.writers.values()):
            w.close()
        self.writers.clear()
        self.subs.clear()
        self.subscribed.clear()

    def total(self, kind: str) -> int:
        return sum(c[kind] for c in self.counts.values())

    @staticmethod
    def _publish_pkt(topic: str, payload: bytes, retain: bool) -> bytes:
        t = topic.encode()
        body = len(t).to_bytes(2, "big") + t + payload
        return bytes([0x30 | (1 if retain else 0)]) + _varint(len(body)) + body

    async def publish(self, topic: str, payload: str, *, retain: bool = False,
                      store: bool | None = None) -> None:
        """Deliver to subscribers. retain=True marks the delivery retained (replay)."""
        data = payload.encode()
        if store if store is not None else retain:
            self.retained[topic] = data
        for cid, topics in list(self.subs.items()):
            if topic in topics and cid in self.writers:
                w = self.writers[cid]
                w.write(self._publish_pkt(topic, data, retain))
                await w.drain()

    async def _read_pkt(self, r: asyncio.StreamReader) -> tuple[int, int, bytes]:
        h = (await r.readexactly(1))[0]
        mult, n = 1, 0
        while True:
            b = (await r.readexactly(1))[0]
            n += (b & 0x7F) * mult
            if not b & 0x80:
                break
            mult *= 128
        return h >> 4, h & 0x0F, await r.readexactly(n) if n else b""

    async def _handle(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        cid = "?"
        try:
            while True:
                typ, flags, body = await self._read_pkt(r)
                if typ == 1:
                    _, i = _str(body, 0)
                    level, cflags = body[i], body[i + 1]
                    i += 4
                    cid, i = _str(body, i)
                    self.counts.setdefault(cid, Counter())
                    self.will_flags[cid] = bool(cflags & 0x04)
                    self.writers[cid] = w
                    self.subs[cid] = set()
                    self.counts[cid]["CONNECT"] += 1
                    assert level == 4, f"MQTT level {level} (fake broker speaks 3.1.1)"
                    w.write(b"\x20\x02\x00\x00")
                    await w.drain()
                    continue
                self.counts.setdefault(cid, Counter())[PKT.get(typ, f"T{typ}")] += 1
                if typ == 8:
                    pid = body[:2]
                    i, granted, new = 2, bytearray(), []
                    while i < len(body):
                        t, i = _str(body, i)
                        qos = body[i]
                        i += 1
                        self.subs.setdefault(cid, set()).add(t)
                        granted.append(min(qos, 1))
                        new.append(t)
                    w.write(bytes([0x90]) + _varint(2 + len(granted)) + pid + bytes(granted))
                    for t in new:
                        if t in self.retained:
                            w.write(self._publish_pkt(t, self.retained[t], True))
                    await w.drain()
                    self.subscribed.set()
                elif typ == 12:
                    w.write(b"\xd0\x00")
                    await w.drain()
                elif typ == 14:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            if self.writers.get(cid) is w:
                del self.writers[cid]
            w.close()
