"""Messages that travel through RabbitMQ.

Signals are "something changed" notices. They carry ids and cursors only, never email
or event content, so the broker and its logs hold no L4 data.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Source = Literal["gmail", "gcal"]


def _now() -> datetime:
    return datetime.now(UTC)


class Signal(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    v: Literal[1] = 1
    delivery_id: str = Field(default_factory=lambda: str(uuid.uuid4()), pattern=r"^[0-9a-f-]{36}$")
    source: Source
    reason: Literal["push", "reconcile"]
    received_at: datetime = Field(default_factory=_now)
    # gmail push
    history_id: int | None = Field(default=None, ge=1)
    # gcal push
    channel_id: str | None = Field(default=None, pattern=r"^jarvis-gcal-[0-9a-f-]{36}$")
    resource_state: Literal["sync", "exists", "not_exists"] | None = None
    message_number: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def _source_fields(self) -> Signal:
        if self.source == "gmail" and (self.channel_id or self.resource_state):
            raise ValueError("gmail signals carry no calendar fields")
        if self.source == "gcal" and self.history_id is not None:
            raise ValueError("gcal signals carry no history_id")
        return self

    @property
    def routing_key(self) -> str:
        return f"notify.{self.source}"


class IngestedEvent(BaseModel):
    """Published to the events stream after raw events are committed (outbox)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    v: Literal[1] = 1
    raw_event_id: int = Field(ge=1)
    source: Source
    kind: str = Field(max_length=64)
    occurred_at: datetime | None = None

    @property
    def routing_key(self) -> str:
        return f"ingested.{self.source}"
