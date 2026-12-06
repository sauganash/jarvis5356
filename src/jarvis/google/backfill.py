"""One-off Gmail backfill for the cold path (milestone 3).

Lists messages newer than N days and stores the ones not yet in ``raw_events``. Rows are
inserted as already-published, so the hot path never reacts to old mail. Safe to re-run:
existing messages are skipped, so an interrupted backfill resumes where it stopped.
Calendar needs no backfill: its first full sync already stored every event.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from googleapiclient.errors import HttpError
from sqlalchemy import select
from sqlalchemy.engine import Engine

from jarvis.db import raw_events, utcnow
from jarvis.google.gmail import SKIP_LABELS, SOURCE, _internal_date, message_payload
from jarvis.state import insert_raw_event

log = logging.getLogger(__name__)

LIST_PAGE = 500
COMMIT_EVERY = 25
GOOGLE_RETRIES = 4  # googleapiclient retries 429/5xx with exponential backoff


@dataclass
class BackfillStats:
    listed: int = 0
    already: int = 0
    inserted: int = 0
    skipped: int = 0
    vanished: int = 0


def list_message_ids(gmail: Any, *, days: int, limit: int) -> list[str]:
    since = utcnow() - timedelta(days=days)
    query = f"after:{int(since.timestamp())}"
    ids: list[str] = []
    page_token = None
    while len(ids) < limit:
        resp = (
            gmail.users()
            .messages()
            .list(userId="me", q=query, pageToken=page_token, maxResults=LIST_PAGE)
            .execute(num_retries=GOOGLE_RETRIES)
        )
        ids += [m["id"] for m in resp.get("messages", []) if isinstance(m.get("id"), str)]
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return ids[:limit]


def _existing(eng: Engine, ids: list[str]) -> set[str]:
    found: set[str] = set()
    with eng.connect() as conn:
        for i in range(0, len(ids), 1_000):
            chunk = ids[i : i + 1_000]
            found |= set(
                conn.execute(
                    select(raw_events.c.external_id).where(
                        raw_events.c.source == SOURCE, raw_events.c.external_id.in_(chunk)
                    )
                ).scalars()
            )
    return found


def _chunks(items: list[str], n: int) -> Iterable[list[str]]:
    for i in range(0, len(items), n):
        yield items[i : i + n]


def backfill_gmail(
    eng: Engine,
    gmail: Any,
    *,
    days: int,
    limit: int,
    max_body_chars: int,
    progress: Callable[[BackfillStats], None] | None = None,
) -> BackfillStats:
    stats = BackfillStats()
    ids = list_message_ids(gmail, days=days, limit=limit)
    stats.listed = len(ids)
    existing = _existing(eng, ids)
    stats.already = len(existing)
    todo = [i for i in ids if i not in existing]

    for chunk in _chunks(todo, COMMIT_EVERY):
        rows: list[dict[str, Any]] = []
        for mid in chunk:
            try:
                msg = (
                    gmail.users()
                    .messages()
                    .get(userId="me", id=mid, format="full")
                    .execute(num_retries=GOOGLE_RETRIES)
                )
            except HttpError as exc:
                if exc.resp.status == 404:  # deleted since listing
                    stats.vanished += 1
                    continue
                raise
            if SKIP_LABELS.intersection(msg.get("labelIds") or []):
                stats.skipped += 1
                continue
            rows.append(msg)
        with eng.begin() as conn:
            for msg in rows:
                if insert_raw_event(
                    conn,
                    source=SOURCE,
                    external_id=msg["id"],
                    kind="gmail.message",
                    occurred_at=_internal_date(msg),
                    payload=message_payload(msg, max_body_chars),
                    published=True,
                ):
                    stats.inserted += 1
        if progress:
            progress(stats)

    log.info(
        "gmail backfill done",
        extra={
            "listed": stats.listed,
            "inserted": stats.inserted,
            "already": stats.already,
            "skipped": stats.skipped,
            "vanished": stats.vanished,
        },
    )
    return stats
