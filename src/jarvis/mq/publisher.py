"""Publisher with confirms and mandatory routing: publish() returns only once the broker
has durably accepted the message, and raises if it could not be routed to a stream."""

from __future__ import annotations

from typing import Protocol

import aio_pika
from aio_pika.abc import AbstractExchange, AbstractRobustConnection
from pydantic import BaseModel

from jarvis.mq import MqUser, connect


class Routable(Protocol):
    @property
    def routing_key(self) -> str: ...


class Publisher:
    def __init__(self, user: MqUser, exchange: str) -> None:
        self._user = user
        self._exchange_name = exchange
        self._conn: AbstractRobustConnection | None = None
        self._exchange: AbstractExchange | None = None

    async def start(self) -> None:
        self._conn = await connect(self._user)
        channel = await self._conn.channel(publisher_confirms=True, on_return_raises=True)
        self._exchange = await channel.get_exchange(self._exchange_name, ensure=True)  # passive

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def publish(self, msg: BaseModel, *, message_id: str | None = None) -> None:
        if self._exchange is None:
            raise RuntimeError("publisher not started")
        routing_key: str = msg.routing_key  # type: ignore[attr-defined]
        await self._exchange.publish(
            aio_pika.Message(
                body=msg.model_dump_json().encode("utf-8"),
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                message_id=message_id,
            ),
            routing_key=routing_key,
            mandatory=True,
            timeout=10,
        )
