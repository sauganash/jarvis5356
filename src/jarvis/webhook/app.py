"""Public webhook: verify -> turn into a content-free Signal -> publish -> 204.

Only POST /hooks/gmail and POST /hooks/gcal should be reachable from the internet
(the tunnel ingress rules enforce this). No docs/OpenAPI endpoints are served.

Status codes matter:
  * 204           ack (both Pub/Sub and Calendar treat 2xx as delivered)
  * 401/403/400   rejected; never retried usefully, never published
  * 503           broker unavailable -> Pub/Sub and Calendar retry with backoff
"""

from __future__ import annotations

import base64
import binascii
import logging
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from typing import Any, Protocol

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from jarvis.config import Settings
from jarvis.signals import Signal
from jarvis.webhook.verify import AuthError, GcalChannelVerifier

log = logging.getLogger(__name__)


class SignalSink(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def publish(self, msg: Signal, *, message_id: str | None = None) -> None: ...


class TokenBucket:
    """Global per-route limiter (we do not trust client-IP headers)."""

    def __init__(self, rate: float, burst: int) -> None:
        self.rate, self.burst = rate, float(burst)
        self.tokens, self.updated = float(burst), time.monotonic()

    def take(self) -> bool:
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.updated) * self.rate)
        self.updated = now
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


class _PubSubMessage(BaseModel):
    model_config = ConfigDict(extra="ignore")
    data: str = Field(max_length=4_096)
    message_id: str | None = Field(default=None, alias="messageId", max_length=128)


class PubSubEnvelope(BaseModel):
    model_config = ConfigDict(extra="ignore")
    message: _PubSubMessage
    subscription: str = Field(max_length=512)


class GmailPushData(BaseModel):
    model_config = ConfigDict(extra="ignore")
    email_address: str = Field(alias="emailAddress", max_length=320)
    history_id: int = Field(alias="historyId", ge=1)


async def read_limited_body(request: Request, limit: int) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None and (not declared.isdigit() or int(declared) > limit):
        raise HTTPException(status_code=413)
    buf = bytearray()
    async for chunk in request.stream():
        buf += chunk
        if len(buf) > limit:
            raise HTTPException(status_code=413)
    return bytes(buf)


def create_app(
    settings: Settings,
    sink: SignalSink,
    *,
    gmail_verifier: Callable[[str], dict[str, Any]] | None,
    gcal_verifier: GcalChannelVerifier | None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await sink.start()
        try:
            yield
        finally:
            await sink.close()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    gmail_bucket = TokenBucket(settings.webhook_rate_per_sec, settings.webhook_rate_burst)
    gcal_bucket = TokenBucket(settings.webhook_rate_per_sec, settings.webhook_rate_burst)

    async def publish(signal: Signal) -> None:
        try:
            await sink.publish(signal, message_id=signal.delivery_id)
        except Exception:  # noqa: BLE001
            log.error(
                "publish failed",
                exc_info=True,
                extra={"source": signal.source, "delivery_id": signal.delivery_id},
            )
            raise HTTPException(status_code=503) from None

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/hooks/gmail", status_code=204)
    async def gmail_hook(request: Request) -> Response:
        if gmail_verifier is None:
            raise HTTPException(status_code=404)
        if not gmail_bucket.take():
            raise HTTPException(status_code=429)
        auth = request.headers.get("authorization", "")
        if not auth.startswith("Bearer ") or len(auth) > 4_096:
            raise HTTPException(status_code=401)
        body = await read_limited_body(request, settings.webhook_max_body)
        try:
            await run_in_threadpool(gmail_verifier, auth[len("Bearer ") :])
        except AuthError as exc:
            log.warning("gmail hook rejected", extra={"reason": str(exc)})
            raise HTTPException(status_code=401) from None

        try:
            envelope = PubSubEnvelope.model_validate_json(body)
            data = GmailPushData.model_validate_json(
                base64.b64decode(envelope.message.data, validate=True)
            )
        except (ValidationError, binascii.Error, ValueError):
            raise HTTPException(status_code=400) from None
        if settings.pubsub_subscription and envelope.subscription != settings.pubsub_subscription:
            raise HTTPException(status_code=403)
        if data.email_address.lower() != settings.need("google_account"):
            log.warning("gmail hook for unexpected mailbox")
            raise HTTPException(status_code=403)

        signal = Signal(source="gmail", reason="push", history_id=data.history_id)
        await publish(signal)
        log.info(
            "gmail signal published",
            extra={"delivery_id": signal.delivery_id, "history_id": data.history_id},
        )
        return Response(status_code=204)

    @app.post("/hooks/gcal", status_code=204)
    async def gcal_hook(request: Request) -> Response:
        if gcal_verifier is None:
            raise HTTPException(status_code=404)
        if not gcal_bucket.take():
            raise HTTPException(status_code=429)
        await read_limited_body(request, settings.webhook_max_body)  # body is empty; drain it
        h = request.headers
        try:
            channel_id = gcal_verifier(h.get("x-goog-channel-id"), h.get("x-goog-channel-token"))
        except AuthError as exc:
            log.warning("gcal hook rejected", extra={"reason": str(exc)})
            raise HTTPException(status_code=401) from None

        state = h.get("x-goog-resource-state", "")
        msg_no = h.get("x-goog-message-number", "")
        if (
            state not in ("sync", "exists", "not_exists")
            or not msg_no.isdigit()
            or len(msg_no) > 20
        ):
            raise HTTPException(status_code=400)
        if state == "sync":
            log.info("gcal channel handshake", extra={"channel_id": channel_id})
            return Response(status_code=204)

        signal = Signal(
            source="gcal",
            reason="push",
            channel_id=channel_id,
            resource_state=state,
            message_number=int(msg_no),
        )  # type: ignore[arg-type]
        await publish(signal)
        log.info(
            "gcal signal published",
            extra={"delivery_id": signal.delivery_id, "channel_id": channel_id},
        )
        return Response(status_code=204)

    return app
