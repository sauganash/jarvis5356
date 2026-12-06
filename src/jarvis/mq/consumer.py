"""Stream consumer with offsets stored in Postgres.

RabbitMQ streams have no requeue / dead-letter: acks are flow control only. So:
  * the handler's DB writes and the new offset commit in ONE transaction
    (a crash replays from the last committed offset; handlers are idempotent);
  * failures are retried in place with backoff, then recorded in ``failed_signals``
    and skipped (``jarvis failed ls`` / ``jarvis failed replay``).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import BaseModel, ValidationError
from sqlalchemy import Engine
from sqlalchemy.engine import Connection

from jarvis.mq import MqUser, connect
from jarvis.signals import Signal
from jarvis.state import load_offset, record_failure, save_offset

log = logging.getLogger(__name__)

Handler = Callable[[Connection, Any], None]  # (conn, validated message)
AfterCommit = Callable[[], Awaitable[None]]


def process_one(
    eng: Engine,
    *,
    consumer: str,
    stream: str,
    offset: int,
    body: bytes,
    handler: Handler,
    max_attempts: int,
    message_model: type[BaseModel] = Signal,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Run ``handler`` exactly-once-per-offset. Returns True on success, False if parked."""
    with eng.begin() as conn:
        last = load_offset(conn, consumer, stream)
    if last is not None and offset <= last:
        return True  # already committed (redelivery after restart)

    try:
        signal = message_model.model_validate_json(body)
    except ValidationError:
        log.warning("invalid signal parked", extra={"stream": stream, "offset": offset})
        with eng.begin() as conn:
            record_failure(
                conn,
                consumer=consumer,
                stream=stream,
                offset=offset,
                signal=None,
                error_type="InvalidSignal",
                attempts=1,
            )
            save_offset(conn, consumer, stream, offset)
        return False

    error_type = "Unknown"
    for attempt in range(1, max_attempts + 1):
        try:
            with eng.begin() as conn:
                handler(conn, signal)
                save_offset(conn, consumer, stream, offset)
            return True
        except Exception as exc:  # noqa: BLE001 - retry any failure, then park it
            error_type = type(exc).__name__
            log.warning(
                "signal handling failed",
                extra={
                    "stream": stream,
                    "offset": offset,
                    "attempt": attempt,
                    "error_type": error_type,
                    "delivery_id": getattr(signal, "delivery_id", None),
                },
            )
            if attempt < max_attempts:
                sleep(min(2**attempt, 30))

    with eng.begin() as conn:
        record_failure(
            conn,
            consumer=consumer,
            stream=stream,
            offset=offset,
            signal=json.loads(signal.model_dump_json()),
            error_type=error_type,
            attempts=max_attempts,
        )
        save_offset(conn, consumer, stream, offset)
    log.error("signal parked after retries", extra={"stream": stream, "offset": offset})
    return False


async def run_stream_consumer(
    eng: Engine,
    *,
    user: MqUser,
    consumer: str,
    stream: str,
    handler: Handler,
    max_attempts: int,
    after_commit: AfterCommit | None = None,
    message_model: type[BaseModel] = Signal,
) -> None:
    with eng.begin() as conn:
        last = load_offset(conn, consumer, stream)
    start: int | str = last + 1 if last is not None else "first"

    conn = await connect(user)
    async with conn:
        channel = await conn.channel()
        await channel.set_qos(prefetch_count=20)  # required for stream consumers
        queue = await channel.get_queue(stream, ensure=True)  # passive: no configure perm needed
        log.info("consumer started", extra={"stream": stream, "start_offset": start})
        # The iterator yields messages sequentially: one signal is fully handled before the next.
        async with queue.iterator(arguments={"x-stream-offset": start}) as messages:
            async for message in messages:
                raw_offset = (message.headers or {}).get("x-stream-offset")
                if not isinstance(raw_offset, int):
                    log.error("message without stream offset", extra={"stream": stream})
                    await message.ack()
                    continue
                await asyncio.to_thread(
                    process_one,
                    eng,
                    consumer=consumer,
                    stream=stream,
                    offset=raw_offset,
                    body=message.body,
                    handler=handler,
                    max_attempts=max_attempts,
                    message_model=message_model,
                )
                await message.ack()
                if after_commit is not None:
                    try:
                        await after_commit()
                    except Exception:  # noqa: BLE001 - outbox retries on next message
                        log.warning(
                            "after_commit hook failed", exc_info=True, extra={"stream": stream}
                        )
