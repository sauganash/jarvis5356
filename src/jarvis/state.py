"""Small data-access helpers shared by workers and the scheduler (parameterised Core only)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection

from jarvis.db import failed_signals, raw_events, stream_offsets, sync_state, utcnow


@dataclass(frozen=True)
class SyncState:
    cursor: str | None
    last_success_at: datetime | None


def get_sync_state(conn: Connection, source: str) -> SyncState | None:
    row = conn.execute(
        select(sync_state.c.cursor, sync_state.c.last_success_at).where(
            sync_state.c.source == source
        )
    ).one_or_none()
    return SyncState(row.cursor, row.last_success_at) if row else None


def set_sync_state(conn: Connection, source: str, cursor: str | None, *, success: bool) -> None:
    now = utcnow()
    values: dict[str, Any] = {"source": source, "cursor": cursor, "updated_at": now}
    if success:
        values["last_success_at"] = now
    stmt = insert(sync_state).values(**values)
    set_ = {k: stmt.excluded[k] for k in values if k != "source"}
    conn.execute(stmt.on_conflict_do_update(index_elements=["source"], set_=set_))


def content_hash(payload: dict[str, Any]) -> bytes:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).digest()


def insert_raw_event(
    conn: Connection,
    *,
    source: str,
    external_id: str,
    kind: str,
    occurred_at: datetime | None,
    payload: dict[str, Any],
    published: bool = False,
) -> bool:
    """Insert once; returns False if (source, external_id) was already ingested.

    ``published=True`` marks the row as already announced, so the outbox never publishes it
    to the hot path (used by backfill: old mail must not trigger actions).
    """
    stmt = (
        insert(raw_events)
        .values(
            source=source,
            external_id=external_id,
            kind=kind,
            occurred_at=occurred_at,
            payload=payload,
            content_hash=content_hash(payload),
            published_at=utcnow() if published else None,
        )
        .on_conflict_do_nothing(constraint="uq_raw_events_source_external")
        .returning(raw_events.c.id)
    )
    return conn.execute(stmt).scalar_one_or_none() is not None


def load_offset(conn: Connection, consumer: str, stream: str) -> int | None:
    return conn.execute(
        select(stream_offsets.c.offset).where(
            stream_offsets.c.consumer == consumer, stream_offsets.c.stream == stream
        )
    ).scalar_one_or_none()


def save_offset(conn: Connection, consumer: str, stream: str, offset: int) -> None:
    stmt = insert(stream_offsets).values(
        consumer=consumer, stream=stream, offset=offset, updated_at=utcnow()
    )
    conn.execute(
        stmt.on_conflict_do_update(
            index_elements=["consumer", "stream"],
            set_={"offset": stmt.excluded.offset, "updated_at": stmt.excluded.updated_at},
        )
    )


def record_failure(
    conn: Connection,
    *,
    consumer: str,
    stream: str,
    offset: int,
    signal: dict[str, Any] | None,
    error_type: str,
    attempts: int,
) -> None:
    conn.execute(
        insert(failed_signals).values(
            consumer=consumer,
            stream=stream,
            offset=offset,
            signal=signal,
            error_type=error_type[:200],
            attempts=attempts,
        )
    )


def unpublished_events(conn: Connection, source: str, limit: int = 100) -> list[Any]:
    return list(
        conn.execute(
            select(
                raw_events.c.id, raw_events.c.source, raw_events.c.kind, raw_events.c.occurred_at
            )
            .where(raw_events.c.source == source, raw_events.c.published_at.is_(None))
            .order_by(raw_events.c.id)
            .limit(limit)
        )
    )


def mark_published(conn: Connection, ids: list[int]) -> None:
    if ids:
        conn.execute(
            update(raw_events).where(raw_events.c.id.in_(ids)).values(published_at=utcnow())
        )
