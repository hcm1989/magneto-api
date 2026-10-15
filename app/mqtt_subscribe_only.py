"""v0.98a: subscribe-only MQTT client wrapper. magneto-api never publishes.

Exposes exactly: async context manager, subscribe(topic, qos) for an allow-listed
topic, and the messages iterator. Every other attribute (publish, will, ...) raises
AttributeError; a Last Will is refused at construction (a will is a broker-side publish).
"""
from __future__ import annotations

from typing import Any, Callable


class SubscribeOnlyClient:
    __slots__ = ("_c", "_allowed")

    def __init__(
        self,
        *,
        factory: Callable[..., Any],
        allowed_topics: tuple[str, ...],
        **kwargs: object,
    ) -> None:
        if "will" in kwargs:
            raise ValueError("SubscribeOnlyClient: no Last Will (magneto-api never publishes)")
        for t in allowed_topics:
            if "+" in t or "#" in t:
                raise ValueError(f"SubscribeOnlyClient: wildcard topic refused: {t!r}")
        object.__setattr__(self, "_allowed", frozenset(allowed_topics))
        object.__setattr__(self, "_c", factory(**kwargs))

    async def __aenter__(self) -> "SubscribeOnlyClient":
        await self._c.__aenter__()
        return self

    async def __aexit__(self, *exc: object) -> object:
        return await self._c.__aexit__(*exc)

    async def subscribe(self, topic: str, qos: int = 1) -> object:
        if topic not in self._allowed:
            raise ValueError(f"SubscribeOnlyClient: topic not allow-listed: {topic!r}")
        return await self._c.subscribe(topic, qos=qos)

    @property
    def messages(self):  # noqa: ANN201 — aiomqtt MessagesIterator
        return self._c.messages

    def __getattr__(self, name: str) -> object:
        raise AttributeError(f"SubscribeOnlyClient: {name!r} is not available (subscribe-only)")

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("SubscribeOnlyClient is immutable")
