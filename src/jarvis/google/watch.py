"""Register and renew Gmail and Calendar push watches."""

from __future__ import annotations

import hashlib
import hmac
import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from googleapiclient.errors import HttpError
from sqlalchemy import Engine, select, update
from sqlalchemy.dialects.postgresql import insert

from jarvis.db import advisory_xact_lock, utcnow, watch_channels
from jarvis.state import get_sync_state, set_sync_state

log = logging.getLogger(__name__)

GMAIL_CHANNEL_ID = "gmail-users-watch"
GCAL_WATCH_DAYS = 7
GCAL_RENEW_BEFORE = timedelta(days=2)


def gcal_channel_token(hmac_key: str, channel_id: str) -> str:
    """Per-channel token = HMAC-SHA256(key, channel_id). Stateless to verify in the webhook."""
    return hmac.new(hmac_key.encode(), channel_id.encode(), hashlib.sha256).hexdigest()


def _from_ms(ms: str | int) -> datetime:
    return datetime.fromtimestamp(int(ms) / 1000, UTC)


def renew_gmail_watch(eng: Engine, gmail: Any, topic: str) -> datetime:
    resp = (
        gmail.users()
        .watch(
            userId="me",
            body={"topicName": topic, "labelIds": ["INBOX"], "labelFilterBehavior": "include"},
        )
        .execute()
    )
    expires = _from_ms(resp["expiration"])
    with eng.begin() as conn:
        stmt = insert(watch_channels).values(
            source="gmail", channel_id=GMAIL_CHANNEL_ID, resource_id=None, expires_at=expires
        )
        conn.execute(
            stmt.on_conflict_do_update(
                index_elements=["channel_id"], set_={"expires_at": expires, "stopped_at": None}
            )
        )
        advisory_xact_lock(conn, "sync:gmail")
        state = get_sync_state(conn, "gmail")
        if state is None or state.cursor is None:
            set_sync_state(conn, "gmail", str(resp["historyId"]), success=True)
    log.info("gmail watch renewed", extra={"expires_at": expires.isoformat()})
    return expires


def renew_gcal_watch(
    eng: Engine, cal: Any, *, calendar_id: str, address: str, hmac_key: str, force: bool = False
) -> datetime | None:
    now = utcnow()
    with eng.begin() as conn:
        active = conn.execute(
            select(
                watch_channels.c.channel_id,
                watch_channels.c.resource_id,
                watch_channels.c.expires_at,
            ).where(watch_channels.c.source == "gcal", watch_channels.c.stopped_at.is_(None))
        ).all()
    if not force and any(r.expires_at - now > GCAL_RENEW_BEFORE for r in active):
        return None

    channel_id = f"jarvis-gcal-{uuid.uuid4()}"
    want_expiry = now + timedelta(days=GCAL_WATCH_DAYS)
    resp = (
        cal.events()
        .watch(
            calendarId=calendar_id,
            body={
                "id": channel_id,
                "type": "web_hook",
                "address": address,
                "token": gcal_channel_token(hmac_key, channel_id),
                "expiration": int(want_expiry.timestamp() * 1000),
            },
        )
        .execute()
    )
    expires = _from_ms(resp["expiration"]) if resp.get("expiration") else want_expiry
    with eng.begin() as conn:
        conn.execute(
            insert(watch_channels).values(
                source="gcal",
                channel_id=channel_id,
                resource_id=resp.get("resourceId"),
                expires_at=expires,
            )
        )
    log.info(
        "gcal watch created", extra={"channel_id": channel_id, "expires_at": expires.isoformat()}
    )

    for old in active:  # stop superseded channels; harmless if Google already expired them
        try:
            cal.channels().stop(
                body={"id": old.channel_id, "resourceId": old.resource_id}
            ).execute()
        except HttpError as exc:
            log.warning(
                "gcal channel stop failed",
                extra={"channel_id": old.channel_id, "status": exc.resp.status},
            )
        with eng.begin() as conn:
            conn.execute(
                update(watch_channels)
                .where(watch_channels.c.channel_id == old.channel_id)
                .values(stopped_at=utcnow())
            )
    return expires
