"""RabbitMQ topology, connections and publishing.

Topology (declared once by ``jarvis mq init`` with the admin user):

  exchange jarvis.signals (topic)  --notify.gmail-->  stream jarvis.s.notify.gmail
                                --notify.gcal--->  stream jarvis.s.notify.gcal
  exchange jarvis.events  (topic)  --ingested.#--->   stream jarvis.s.events.ingested

Each process logs in as its own least-privilege user (see USERS).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import aio_pika
from aio_pika.abc import AbstractRobustConnection

from jarvis.config import get_settings
from jarvis.secretstore import read_secret

EX_SIGNALS = "jarvis.signals"
EX_EVENTS = "jarvis.events"
STREAM_GMAIL = "jarvis.s.notify.gmail"
STREAM_GCAL = "jarvis.s.notify.gcal"
STREAM_INGESTED = "jarvis.s.events.ingested"

BINDINGS: dict[str, tuple[str, str]] = {
    STREAM_GMAIL: (EX_SIGNALS, "notify.gmail"),
    STREAM_GCAL: (EX_SIGNALS, "notify.gcal"),
    STREAM_INGESTED: (EX_EVENTS, "ingested.#"),
}

MqUser = Literal["webhook", "scheduler", "worker", "agent"]


@dataclass(frozen=True)
class Perms:
    configure: str
    write: str
    read: str


# Regexes are RabbitMQ permission patterns. "^$" means "nothing".
USERS: dict[MqUser, Perms] = {
    "webhook": Perms(configure="^$", write=r"^jarvis\.signals$", read="^$"),
    "scheduler": Perms(configure="^$", write=r"^jarvis\.signals$", read="^$"),
    "worker": Perms(
        configure="^$", write=r"^jarvis\.events$", read=r"^jarvis\.s\.notify\.(gmail|gcal)$"
    ),
    # Milestone 4 (hot path) consumes ingested events.
    "agent": Perms(configure="^$", write="^$", read=r"^jarvis\.s\.events\.ingested$"),
}


async def connect(user: MqUser | Literal["admin"]) -> AbstractRobustConnection:
    s = get_settings()
    return await aio_pika.connect_robust(
        host=s.rabbit_host,
        port=s.rabbit_port,
        login=f"jarvis_{user}",
        password=read_secret(f"rabbit_{user}_password"),
        virtualhost=s.rabbit_vhost,
        client_properties={"connection_name": f"jarvis-{user}"},
        timeout=15,
    )
