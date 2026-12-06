"""Gmail incremental sync driven by historyId.

Email content is untrusted input: we store it as data (bounded size, text only) and never
execute or render it. Downstream LLM prompts must treat it as data, not instructions.
"""

from __future__ import annotations

import base64
import binascii
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from typing import Any

from googleapiclient.errors import HttpError
from sqlalchemy.engine import Connection

from jarvis.db import advisory_xact_lock
from jarvis.signals import Signal
from jarvis.state import get_sync_state, insert_raw_event, set_sync_state

log = logging.getLogger(__name__)

SOURCE = "gmail"
SKIP_LABELS = frozenset({"SPAM", "DRAFT", "TRASH"})
HEADERS_KEPT = ("from", "to", "cc", "subject", "date", "list-id")
MAX_RECOVERY_MESSAGES = 2_000


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in ("script", "style"):
            self._skip += 1

    def handle_endtag(self, tag: str) -> None:
        if tag in ("script", "style") and self._skip:
            self._skip -= 1

    def handle_data(self, data: str) -> None:
        if not self._skip and data.strip():
            self.parts.append(data.strip())


def html_to_text(html: str) -> str:
    parser = _TextExtractor()
    parser.feed(html)
    return "\n".join(parser.parts)


def _b64url(data: str) -> str:
    try:
        raw = base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))
    except (binascii.Error, ValueError):
        return ""
    return raw.decode("utf-8", errors="replace")


def _walk_parts(part: dict[str, Any], depth: int = 0) -> tuple[list[str], list[str]]:
    """Collect text/plain and text/html bodies (bounded recursion for hostile MIME trees)."""
    plain: list[str] = []
    html: list[str] = []
    if depth > 10:
        return plain, html
    mime = part.get("mimeType", "")
    data = (part.get("body") or {}).get("data")
    if data and mime == "text/plain":
        plain.append(_b64url(data))
    elif data and mime == "text/html":
        html.append(_b64url(data))
    for child in part.get("parts") or []:
        p, h = _walk_parts(child, depth + 1)
        plain += p
        html += h
    return plain, html


def message_payload(msg: dict[str, Any], max_chars: int) -> dict[str, Any]:
    payload = msg.get("payload") or {}
    headers = {
        h["name"].lower(): str(h.get("value", ""))[:2_000]
        for h in payload.get("headers") or []
        if isinstance(h, dict) and str(h.get("name", "")).lower() in HEADERS_KEPT
    }
    plain, html = _walk_parts(payload)
    body = "\n".join(plain) if plain else html_to_text("\n".join(html))
    return {
        "id": msg["id"],
        "thread_id": msg.get("threadId"),
        "label_ids": msg.get("labelIds") or [],
        "headers": headers,
        "snippet": (msg.get("snippet") or "")[:500],
        "body_text": body[:max_chars],
        "body_truncated": len(body) > max_chars,
    }


def _internal_date(msg: dict[str, Any]) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(msg["internalDate"]) / 1000, UTC)
    except (KeyError, ValueError, TypeError):
        return None


def _list_history(gmail: Any, start: int) -> tuple[list[str], int]:
    ids: list[str] = []
    page_token = None
    latest = start
    while True:
        resp = (
            gmail.users()
            .history()
            .list(
                userId="me",
                startHistoryId=str(start),
                historyTypes=["messageAdded"],
                pageToken=page_token,
                maxResults=500,
            )
            .execute()
        )
        latest = max(latest, int(resp.get("historyId", latest)))
        for h in resp.get("history", []):
            for added in h.get("messagesAdded", []):
                mid = (added.get("message") or {}).get("id")
                if mid and mid not in ids:
                    ids.append(mid)
        page_token = resp.get("nextPageToken")
        if not page_token:
            return ids, latest


def _list_since(gmail: Any, since: datetime) -> list[str]:
    """Recovery path when the stored historyId is too old (history.list -> 404)."""
    ids: list[str] = []
    page_token = None
    query = f"after:{int(since.timestamp())}"
    while len(ids) < MAX_RECOVERY_MESSAGES:
        resp = (
            gmail.users()
            .messages()
            .list(userId="me", q=query, pageToken=page_token, maxResults=500)
            .execute()
        )
        ids += [m["id"] for m in resp.get("messages", [])]
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return ids[:MAX_RECOVERY_MESSAGES]


def handle_signal(
    conn: Connection, signal: Signal, *, service: Callable[[], Any], max_body_chars: int
) -> None:
    advisory_xact_lock(conn, "sync:gmail")
    state = get_sync_state(conn, SOURCE)
    gmail = service()

    if state is None or state.cursor is None:
        # No cursor yet (watch not registered): start from "now". Backfill is milestone 3.
        profile = gmail.users().getProfile(userId="me").execute()
        set_sync_state(conn, SOURCE, str(profile["historyId"]), success=True)
        log.info("gmail cursor bootstrapped")
        return

    cursor = int(state.cursor)
    if signal.reason == "push" and signal.history_id is not None and signal.history_id <= cursor:
        return  # already covered by an earlier sync

    try:
        ids, new_cursor = _list_history(gmail, cursor)
    except HttpError as exc:
        if exc.resp.status != 404:
            raise
        log.warning("gmail historyId expired; recovering by time window")
        new_cursor = int(gmail.users().getProfile(userId="me").execute()["historyId"])
        since = (state.last_success_at or datetime.now(UTC) - timedelta(days=7)) - timedelta(
            hours=1
        )
        ids = _list_since(gmail, since)

    inserted = skipped = 0
    for mid in ids:
        try:
            msg = gmail.users().messages().get(userId="me", id=mid, format="full").execute()
        except HttpError as exc:
            if exc.resp.status == 404:  # deleted before we fetched it
                continue
            raise
        if SKIP_LABELS.intersection(msg.get("labelIds") or []):
            skipped += 1
            continue
        if insert_raw_event(
            conn,
            source=SOURCE,
            external_id=msg["id"],
            kind="gmail.message",
            occurred_at=_internal_date(msg),
            payload=message_payload(msg, max_body_chars),
        ):
            inserted += 1

    set_sync_state(conn, SOURCE, str(new_cursor), success=True)
    log.info(
        "gmail synced",
        extra={"seen": len(ids), "inserted": inserted, "skipped": skipped, "reason": signal.reason},
    )
