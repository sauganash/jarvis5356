"""Fetch consumers: notify.gmail / notify.gcal streams -> Google API -> raw_events (+ outbox)."""

from __future__ import annotations

import asyncio
import functools
import logging
from typing import Literal

from sqlalchemy import Engine

from jarvis.config import get_settings
from jarvis.db import engine
from jarvis.google import calendar_service, gcal, gmail, gmail_service, load_credentials
from jarvis.mq import EX_EVENTS, STREAM_GCAL, STREAM_GMAIL
from jarvis.mq.consumer import run_stream_consumer
from jarvis.mq.publisher import Publisher
from jarvis.signals import IngestedEvent
from jarvis.state import mark_published, unpublished_events

log = logging.getLogger(__name__)

WorkerName = Literal["gmail", "gcal"]


def _mark(eng: Engine, ids: list[int]) -> None:
    with eng.begin() as conn:
        mark_published(conn, ids)


async def flush_outbox(eng: Engine, events: Publisher, source: str) -> int:
    """Publish committed-but-unpublished raw events. At-least-once: consumers dedupe by id."""
    total = 0
    while True:

        def _fetch() -> list:
            with eng.begin() as conn:
                return unpublished_events(conn, source)

        rows = await asyncio.to_thread(_fetch)
        if not rows:
            return total
        done: list[int] = []
        try:
            for r in rows:
                await events.publish(
                    IngestedEvent(
                        raw_event_id=r.id, source=r.source, kind=r.kind, occurred_at=r.occurred_at
                    ),
                    message_id=f"raw-{r.id}",
                )
                done.append(r.id)
        finally:
            await asyncio.to_thread(_mark, eng, done)
        total += len(done)


async def run_workers(which: list[WorkerName]) -> None:
    s = get_settings()
    eng = engine("app")
    creds = load_credentials()  # one credential object; services are built per signal
    events = Publisher("worker", EX_EVENTS)
    await events.start()

    tasks = []
    if "gmail" in which:
        handler = functools.partial(
            gmail.handle_signal,
            service=lambda: gmail_service(creds),
            max_body_chars=s.gmail_max_body_chars,
        )
        tasks.append(
            run_stream_consumer(
                eng,
                user="worker",
                consumer="fetch-gmail",
                stream=STREAM_GMAIL,
                handler=handler,
                max_attempts=s.consumer_max_attempts,
                after_commit=functools.partial(flush_outbox, eng, events, "gmail"),
            )
        )
        await flush_outbox(eng, events, "gmail")
    if "gcal" in which:
        handler = functools.partial(
            gcal.handle_signal,
            service=lambda: calendar_service(creds),
            calendar_id=s.gcal_calendar_id,
        )
        tasks.append(
            run_stream_consumer(
                eng,
                user="worker",
                consumer="fetch-gcal",
                stream=STREAM_GCAL,
                handler=handler,
                max_attempts=s.consumer_max_attempts,
                after_commit=functools.partial(flush_outbox, eng, events, "gcal"),
            )
        )
        await flush_outbox(eng, events, "gcal")
    try:
        await asyncio.gather(*tasks)
    finally:
        await events.close()
