"""One-off Gmail backfill for the cold path (milestone 3).

Lists messages newer than N days and stores the ones not yet in ``raw_events``. Rows are
inserted as already-published, so the hot path never reacts to old mail. Safe to re-run:
existing messages are skipped, so an interrupted backfill resumes where it stopped.
Calendar needs no backfill: its first full sync already stored every event.
"""

from __future__ import annotations

import logging
import time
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
GOOGLE_RETRIES = 4  # googleapiclient's own short retries (429, 5xx, 403 rate limits)
# Gmail's per-user limits recover over tens of seconds to minutes, longer than the client's
# own retries wait, so back off further before giving up.
RATE_LIMIT_WAITS = (30, 60, 120, 240)


class BackfillPaused(RuntimeError):
    """Gmail kept rate-limiting. Progress so far is saved; re-run to resume."""


def is_rate_limited(exc: HttpError) -> bool:
    status = exc.resp.status
    if status == 429:
        return True
    if status != 403:
        return False
    reasons = [str(d.get("reason", "")) for d in (exc.error_details or []) if isinstance(d, dict)]
    text = " ".join(reasons + [str(exc.reason or "")]).lower()
    return "ratelimitexceeded" in text or "rate limit" in text or "too many" in text


class Pacer:
    """Spaces calls to at most ``per_second`` (single-threaded backfill)."""

    def __init__(self, per_second: float, clock=time.monotonic, sleep=time.sleep) -> None:  # type: ignore[no-untyped-def]
        self._interval = 1.0 / per_second
        self._next = 0.0
        self._clock = clock
        self._sleep = sleep

    def wait(self) -> None:
        now = self._clock()
        if now < self._next:
            self._sleep(self._next - now)
            now = self._next
        self._next = now + self._interval


def execute(request: Any, *, sleep: Callable[[float], None] = time.sleep) -> Any:
    for wait in (*RATE_LIMIT_WAITS, None):
        try:
            return request.execute(num_retries=GOOGLE_RETRIES)
        except HttpError as exc:
            if not is_rate_limited(exc):
                raise
            if wait is None:
                raise BackfillPaused("Gmail is still rate-limiting") from None
            log.warning("gmail rate limited; backing off", extra={"wait_s": wait})
            sleep(wait)
    raise AssertionError("unreachable")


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
        resp = execute(
            gmail.users()
            .messages()
            .list(userId="me", q=query, pageToken=page_token, maxResults=LIST_PAGE)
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


def _save(
    eng: Engine, rows: list[dict[str, Any]], stats: BackfillStats, max_body_chars: int
) -> None:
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


def backfill_gmail(
    eng: Engine,
    gmail: Any,
    *,
    days: int,
    limit: int,
    max_body_chars: int,
    per_second: float = 5.0,
    progress: Callable[[BackfillStats], None] | None = None,
) -> BackfillStats:
    """Raises BackfillPaused (with ``stats`` attached) if Gmail keeps rate-limiting."""
    stats = BackfillStats()
    pacer = Pacer(per_second)
    ids = list_message_ids(gmail, days=days, limit=limit)
    stats.listed = len(ids)
    existing = _existing(eng, ids)
    stats.already = len(existing)
    todo = [i for i in ids if i not in existing]

    for chunk in _chunks(todo, COMMIT_EVERY):
        rows: list[dict[str, Any]] = []
        for mid in chunk:
            pacer.wait()
            try:
                msg = execute(gmail.users().messages().get(userId="me", id=mid, format="full"))
            except BackfillPaused as exc:
                _save(eng, rows, stats, max_body_chars)  # keep what was fetched in this chunk
                exc.stats = stats  # type: ignore[attr-defined]
                raise
            except HttpError as exc:
                if exc.resp.status == 404:  # deleted since listing
                    stats.vanished += 1
                    continue
                raise
            if SKIP_LABELS.intersection(msg.get("labelIds") or []):
                stats.skipped += 1
                continue
            rows.append(msg)
        _save(eng, rows, stats, max_body_chars)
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
