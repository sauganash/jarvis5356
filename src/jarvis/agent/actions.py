"""Execute approved actions, record the user's decisions, and learn from them.

Execution is idempotent: the calendar event id is derived from the action id, so a retry
after a crash (or a second executor) gets 409 from Google instead of a duplicate event.
Actions are claimed with a conditional UPDATE (approved -> executing) before the API call.
"""

from __future__ import annotations

import base64
import hashlib
import logging
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from googleapiclient.errors import HttpError
from sqlalchemy import select, update
from sqlalchemy.engine import Connection, Engine

from jarvis.db import agent_actions, utcnow
from jarvis.memory import store

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
STUCK_AFTER = timedelta(minutes=10)


def calendar_event_id(action_id: int) -> str:
    """Google requires base32hex characters (a-v, 0-9), 5-1024 long."""
    digest = hashlib.sha256(f"jarvis-action-{action_id}".encode()).digest()
    return base64.b32hexencode(digest).decode().lower().rstrip("=")


def event_body(action_id: int, params: dict[str, Any]) -> dict[str, Any]:
    notes = params.get("notes") or ""
    footer = f"Added by Jarvis (action #{action_id})."
    body: dict[str, Any] = {
        "id": calendar_event_id(action_id),
        "summary": params["title"],
        "description": f"{notes}\n\n{footer}" if notes else footer,
        "start": {"dateTime": params["start"], "timeZone": params["time_zone"]},
        "end": {"dateTime": params["end"], "timeZone": params["time_zone"]},
        "reminders": {
            "useDefault": False,
            "overrides": [{"method": "popup", "minutes": m} for m in params["reminders"]],
        },
        "extendedProperties": {"private": {"jarvis_action": str(action_id)}},
    }
    if params.get("location"):
        body["location"] = params["location"]
    return body


def _claim(eng: Engine, action_id: int) -> Any:
    with eng.begin() as conn:
        return conn.execute(
            update(agent_actions)
            .where(agent_actions.c.id == action_id, agent_actions.c.status == "approved")
            .values(status="executing", attempts=agent_actions.c.attempts + 1, updated_at=utcnow())
            .returning(agent_actions)
        ).one_or_none()


def _finish(eng: Engine, action_id: int, **values: Any) -> None:
    with eng.begin() as conn:
        conn.execute(
            update(agent_actions)
            .where(agent_actions.c.id == action_id)
            .values(updated_at=utcnow(), **values)
        )


def execute_one(eng: Engine, action_id: int, calendar: Any, calendar_id: str) -> str | None:
    """Run one approved action. Returns the resulting status, or None if not claimable."""
    row = _claim(eng, action_id)
    if row is None:
        return None
    body = event_body(row.id, row.params)
    try:
        calendar.events().insert(calendarId=calendar_id, body=body).execute(num_retries=3)
    except HttpError as exc:
        if exc.resp.status != 409:  # 409: created by an earlier attempt
            status = "failed" if row.attempts >= MAX_ATTEMPTS else "approved"
            _finish(eng, row.id, status=status, error_type=f"HttpError{exc.resp.status}")
            log.warning(
                "action failed",
                extra={"action_id": row.id, "http_status": exc.resp.status, "status": status},
            )
            return status
    _finish(
        eng, row.id, status="done", external_id=body["id"], executed_at=utcnow(), error_type=None
    )
    log.info("action done", extra={"action_id": row.id, "kind": row.kind})
    return "done"


def execute_approved(eng: Engine, calendar_factory: Callable[[], Any], calendar_id: str) -> int:
    """Execute every approved action, after returning stuck ones to 'approved'."""
    with eng.begin() as conn:
        conn.execute(
            update(agent_actions)
            .where(
                agent_actions.c.status == "executing",
                agent_actions.c.updated_at < utcnow() - STUCK_AFTER,
            )
            .values(status="approved", updated_at=utcnow())
        )
        ids = list(
            conn.execute(
                select(agent_actions.c.id)
                .where(agent_actions.c.status == "approved")
                .order_by(agent_actions.c.id)
            ).scalars()
        )
    if not ids:
        return 0
    cal = calendar_factory()
    return sum(1 for i in ids if execute_one(eng, i, cal, calendar_id) == "done")


def expire_proposals(eng: Engine) -> int:
    with eng.begin() as conn:
        return conn.execute(
            update(agent_actions)
            .where(agent_actions.c.status == "proposed", agent_actions.c.starts_at < utcnow())
            .values(status="expired", updated_at=utcnow())
        ).rowcount


# --------------------------------------------------------------------------- user decisions
def _describe(params: dict[str, Any]) -> str:
    day = str(params.get("start", ""))[:10]
    return f"'{params.get('title', '')}' on {day}"


def remember(
    conn: Connection,
    text: str,
    raw_event_id: int,
    embed: Callable[[str], list[float]],
) -> int:
    """Store the user's reaction as an episodic memory, so later decisions take it into
    account (the feedback loop in the design)."""
    return store.insert_memory(
        conn,
        mem_type="episodic",
        text=text,
        about="user",
        confidence=1.0,
        embedding=embed(text),
        source_event_ids=[raw_event_id],
        evidence_at=utcnow(),
        attrs={"origin": "agent_feedback"},
    )


def approve(conn: Connection, action_id: int, embed: Callable[[str], list[float]]) -> bool:
    row = conn.execute(
        update(agent_actions)
        .where(agent_actions.c.id == action_id, agent_actions.c.status == "proposed")
        .values(status="approved", decided_at=utcnow(), updated_at=utcnow())
        .returning(agent_actions.c.params, agent_actions.c.raw_event_id)
    ).one_or_none()
    if row is None:
        return False
    remember(
        conn,
        f"The user accepted Jarvis's suggestion to add {_describe(row.params)} to their calendar.",
        row.raw_event_id,
        embed,
    )
    return True


def reject(
    conn: Connection,
    action_id: int,
    embed: Callable[[str], list[float]],
    reason: str | None = None,
) -> bool:
    row = conn.execute(
        update(agent_actions)
        .where(agent_actions.c.id == action_id, agent_actions.c.status == "proposed")
        .values(status="rejected", decided_at=utcnow(), updated_at=utcnow())
        .returning(agent_actions.c.params, agent_actions.c.raw_event_id)
    ).one_or_none()
    if row is None:
        return False
    text = (
        f"The user declined Jarvis's suggestion to add {_describe(row.params)} to their calendar."
    )
    if reason:
        text += f" Their reason: {' '.join(reason.split())[:300]}"
    remember(conn, text, row.raw_event_id, embed)
    return True


def note_removed(
    conn: Connection, action_id: int, raw_event_id: int, embed: Callable[[str], list[float]]
) -> bool:
    """The user deleted a calendar event Jarvis created: remember that it was unwanted."""
    row = conn.execute(
        update(agent_actions)
        .where(agent_actions.c.id == action_id, agent_actions.c.status == "done")
        .values(status="removed", updated_at=utcnow())
        .returning(agent_actions.c.params)
    ).one_or_none()
    if row is None:
        return False
    remember(
        conn,
        f"The user removed {_describe(row.params)}, which Jarvis had added, from their calendar.",
        raw_event_id,
        embed,
    )
    return True
