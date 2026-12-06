"""Google Calendar incremental sync driven by nextSyncToken."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any

from googleapiclient.errors import HttpError
from sqlalchemy.engine import Connection

from jarvis.db import advisory_xact_lock
from jarvis.signals import Signal
from jarvis.state import get_sync_state, insert_raw_event, set_sync_state

log = logging.getLogger(__name__)

SOURCE = "gcal"
MAX_DESCRIPTION = 8_000


def event_payload(ev: dict[str, Any]) -> dict[str, Any]:
    """Keep what memory extraction needs; drop attendee emails (L3) except a count."""
    return {
        "id": ev["id"],
        "status": ev.get("status"),
        "summary": (ev.get("summary") or "")[:500],
        "description": (ev.get("description") or "")[:MAX_DESCRIPTION],
        "location": (ev.get("location") or "")[:500],
        "start": ev.get("start"),
        "end": ev.get("end"),
        "recurring_event_id": ev.get("recurringEventId"),
        "recurrence": ev.get("recurrence"),
        "created": ev.get("created"),
        "updated": ev.get("updated"),
        "organizer_self": bool((ev.get("organizer") or {}).get("self")),
        "attendee_count": len(ev.get("attendees") or []),
        "event_type": ev.get("eventType"),
        # set on events Jarvis created (milestone 4), so it never reacts to its own writes
        "jarvis_action": ((ev.get("extendedProperties") or {}).get("private") or {}).get(
            "jarvis_action"
        ),
    }


def _parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _list_events(cal: Any, calendar_id: str, sync_token: str | None) -> tuple[list[dict], str]:
    """Full sync when sync_token is None, otherwise incremental. Params must match both ways."""
    events: list[dict] = []
    page_token = None
    while True:
        kwargs: dict[str, Any] = {
            "calendarId": calendar_id,
            "showDeleted": True,
            "maxResults": 250,
            "pageToken": page_token,
        }
        if sync_token:
            kwargs["syncToken"] = sync_token
        resp = cal.events().list(**kwargs).execute()
        events += resp.get("items", [])
        page_token = resp.get("nextPageToken")
        if not page_token:
            return events, resp["nextSyncToken"]


def handle_signal(
    conn: Connection, signal: Signal, *, service: Callable[[], Any], calendar_id: str
) -> None:
    if signal.resource_state == "sync":
        return  # channel handshake; nothing changed yet
    advisory_xact_lock(conn, "sync:gcal")
    state = get_sync_state(conn, SOURCE)
    cal = service()
    token = state.cursor if state else None

    try:
        events, next_token = _list_events(cal, calendar_id, token)
    except HttpError as exc:
        if exc.resp.status != 410 or token is None:
            raise
        log.warning("gcal sync token invalid; full resync")
        events, next_token = _list_events(cal, calendar_id, None)

    inserted = 0
    for ev in events:
        kind = "gcal.event.cancelled" if ev.get("status") == "cancelled" else "gcal.event"
        version = ev.get("etag") or ev.get("updated") or ""
        if insert_raw_event(
            conn,
            source=SOURCE,
            external_id=f"{ev['id']}:{version}",
            kind=kind,
            occurred_at=_parse_ts(ev.get("updated")),
            payload=event_payload(ev),
        ):
            inserted += 1

    set_sync_state(conn, SOURCE, next_token, success=True)
    log.info(
        "gcal synced",
        extra={
            "seen": len(events),
            "inserted": inserted,
            "full_sync": token is None,
            "reason": signal.reason,
        },
    )
