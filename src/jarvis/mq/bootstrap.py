"""``jarvis mq init``: create vhost, users, permissions (management API) and topology (AMQP).

Runs with the admin account; idempotent. The management API is only reachable on
localhost / the compose network - it is never exposed through the tunnel.
"""

from __future__ import annotations

import logging
from urllib.parse import quote

import aio_pika
import httpx

from jarvis.config import get_settings
from jarvis.mq import BINDINGS, EX_EVENTS, EX_SIGNALS, USERS, connect
from jarvis.secretstore import read_secret

log = logging.getLogger(__name__)


def ensure_users() -> None:
    s = get_settings()
    vhost = quote(s.rabbit_vhost, safe="")
    base = f"http://{s.rabbit_host}:{s.rabbit_mgmt_port}/api"
    auth = ("jarvis_admin", read_secret("rabbit_admin_password"))
    with httpx.Client(base_url=base, auth=auth, timeout=15) as http:
        http.put(f"/vhosts/{vhost}").raise_for_status()
        http.put(
            f"/permissions/{vhost}/jarvis_admin",
            json={"configure": ".*", "write": ".*", "read": ".*"},
        ).raise_for_status()
        for user, perms in USERS.items():
            name = f"jarvis_{user}"
            http.put(
                f"/users/{name}",
                json={"password": read_secret(f"rabbit_{user}_password"), "tags": ""},
            ).raise_for_status()
            http.put(
                f"/permissions/{vhost}/{name}",
                json={"configure": perms.configure, "write": perms.write, "read": perms.read},
            ).raise_for_status()
            log.info("rabbitmq user ensured", extra={"mq_user": name})
        resp = http.delete("/users/guest")
        if resp.status_code not in (204, 404):
            resp.raise_for_status()


async def ensure_topology() -> None:
    s = get_settings()
    conn = await connect("admin")
    async with conn:
        ch = await conn.channel()
        exchanges = {
            name: await ch.declare_exchange(name, aio_pika.ExchangeType.TOPIC, durable=True)
            for name in (EX_SIGNALS, EX_EVENTS)
        }
        for stream, (exchange, routing_key) in BINDINGS.items():
            q = await ch.declare_queue(
                stream,
                durable=True,
                arguments={
                    "x-queue-type": "stream",
                    "x-max-age": s.stream_max_age,
                    "x-max-length-bytes": s.stream_max_bytes,
                    "x-stream-max-segment-size-bytes": 50_000_000,
                },
            )
            await q.bind(exchanges[exchange], routing_key=routing_key)
            log.info("stream ensured", extra={"stream": stream, "routing_key": routing_key})
