"""Memory table operations and decay-weighted retrieval (parameterised SQLAlchemy Core)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import delete, func, select, text, update
from sqlalchemy.engine import Connection

from jarvis.db import memories, memory_candidates, utcnow

MAX_SOURCE_IDS = 100
LIVE = ("active", "pending")


def strength(last_confirmed_at: datetime, now: datetime, half_life_days: float) -> float:
    """Exponential decay: 1.0 when just confirmed, 0.5 after one half-life."""
    days = max((now - last_confirmed_at).total_seconds() / 86_400, 0.0)
    return 2.0 ** (-days / half_life_days)


def combine_confidence(a: float, b: float) -> float:
    """Independent evidence raises confidence: 1 - (1-a)(1-b), capped below certainty."""
    return min(1 - (1 - a) * (1 - b), 0.99)


def initial_status(mem_type: str) -> str:
    # Standing rules may later drive automatic actions, so a person confirms each one.
    return "pending" if mem_type == "procedural" else "active"


def _merge_ids(old: list[int], new: list[int]) -> list[int]:
    merged = sorted(set(old) | set(new))
    return merged[-MAX_SOURCE_IDS:]


def _tune_vector_scan(conn: Connection) -> None:
    """Filtered HNSW scans can return fewer rows than LIMIT; widen and iterate (pgvector 0.8)."""
    conn.execute(text("SET LOCAL hnsw.ef_search = 100"))
    conn.execute(text("SET LOCAL hnsw.iterative_scan = relaxed_order"))


@dataclass(frozen=True)
class Neighbor:
    id: int
    type: str
    text: str
    status: str
    confidence: float
    last_confirmed_at: datetime
    similarity: float


def nearest(conn: Connection, embedding: list[float], mem_type: str, k: int = 5) -> list[Neighbor]:
    _tune_vector_scan(conn)
    dist = memories.c.embedding.cosine_distance(embedding)
    rows = conn.execute(
        select(
            memories.c.id,
            memories.c.type,
            memories.c.text,
            memories.c.status,
            memories.c.confidence,
            memories.c.last_confirmed_at,
            (1 - dist).label("similarity"),
        )
        .where(memories.c.type == mem_type, memories.c.status.in_(LIVE))
        .order_by(dist)
        .limit(k)
    )
    return [Neighbor(**r._mapping) for r in rows]


def insert_memory(
    conn: Connection,
    *,
    mem_type: str,
    text: str,
    about: str | None,
    confidence: float,
    embedding: list[float],
    source_event_ids: list[int],
    evidence_at: datetime | None,
    attrs: dict[str, Any] | None = None,
    status: str | None = None,
) -> int:
    seen = evidence_at or utcnow()
    return conn.execute(
        memories.insert()
        .values(
            type=mem_type,
            text=text,
            about=about,
            attrs=attrs or {},
            embedding=embedding,
            confidence=confidence,
            status=status or initial_status(mem_type),
            source_event_ids=_merge_ids([], source_event_ids),
            first_seen_at=seen,
            last_confirmed_at=seen,
        )
        .returning(memories.c.id)
    ).scalar_one()


def reinforce(
    conn: Connection,
    memory_id: int,
    *,
    confidence: float,
    source_event_ids: list[int],
    evidence_at: datetime | None,
) -> None:
    row = conn.execute(
        select(memories.c.confidence, memories.c.source_event_ids, memories.c.last_confirmed_at)
        .where(memories.c.id == memory_id)
        .with_for_update()
    ).one()
    last = row.last_confirmed_at
    if evidence_at is not None and evidence_at > last:
        last = evidence_at
    conn.execute(
        update(memories)
        .where(memories.c.id == memory_id)
        .values(
            confidence=combine_confidence(row.confidence, confidence),
            source_event_ids=_merge_ids(row.source_event_ids, source_event_ids),
            evidence_count=memories.c.evidence_count + 1,
            last_confirmed_at=last,
            updated_at=utcnow(),
        )
    )


def supersede(conn: Connection, old_id: int, new_id: int) -> None:
    conn.execute(
        update(memories)
        .where(memories.c.id == old_id)
        .values(status="superseded", superseded_by=new_id, updated_at=utcnow())
    )


def get(conn: Connection, memory_id: int) -> Any:
    return conn.execute(select(memories).where(memories.c.id == memory_id)).one_or_none()


def edit(conn: Connection, memory_id: int, text: str, embedding: list[float]) -> bool:
    now = utcnow()
    res = conn.execute(
        update(memories)
        .where(memories.c.id == memory_id, memories.c.status.in_(LIVE))
        .values(
            text=text,
            embedding=embedding,
            user_edited=True,
            confidence=1.0,
            status="active",
            last_confirmed_at=now,
            updated_at=now,
        )
    )
    return res.rowcount == 1


def confirm(conn: Connection, memory_id: int) -> bool:
    now = utcnow()
    res = conn.execute(
        update(memories)
        .where(memories.c.id == memory_id, memories.c.status.in_(LIVE))
        .values(status="active", confidence=1.0, last_confirmed_at=now, updated_at=now)
    )
    return res.rowcount == 1


def forget(conn: Connection, memory_id: int) -> int:
    """Hard delete: the memory, the older versions it replaced, and staged candidates
    that hold copies of their text. Returns the number of memories deleted."""
    ids = {memory_id}
    frontier = {memory_id}
    while frontier:
        older = set(
            conn.execute(
                select(memories.c.id).where(memories.c.superseded_by.in_(list(frontier)))
            ).scalars()
        )
        frontier = older - ids
        ids |= older
    id_list = list(ids)
    conn.execute(delete(memory_candidates).where(memory_candidates.c.memory_id.in_(id_list)))
    return conn.execute(delete(memories).where(memories.c.id.in_(id_list))).rowcount


@dataclass(frozen=True)
class Hit:
    id: int
    type: str
    status: str
    text: str
    confidence: float
    last_confirmed_at: datetime
    similarity: float
    strength: float

    @property
    def score(self) -> float:
        return self.similarity * self.strength


def search(
    conn: Connection,
    query_embedding: list[float],
    *,
    half_life_days: float,
    k: int = 10,
    types: list[str] | None = None,
    include_pending: bool = False,
    now: datetime | None = None,
) -> list[Hit]:
    """Nearest memories re-ranked by similarity x decay strength."""
    now = now or utcnow()
    _tune_vector_scan(conn)
    dist = memories.c.embedding.cosine_distance(query_embedding)
    statuses = list(LIVE) if include_pending else ["active"]
    stmt = (
        select(
            memories.c.id,
            memories.c.type,
            memories.c.status,
            memories.c.text,
            memories.c.confidence,
            memories.c.last_confirmed_at,
            (1 - dist).label("similarity"),
        )
        .where(memories.c.status.in_(statuses))
        .order_by(dist)
        .limit(k * 5)  # candidate pool for re-ranking
    )
    if types:
        stmt = stmt.where(memories.c.type.in_(types))
    hits = [
        Hit(
            **r._mapping,
            strength=strength(r.last_confirmed_at, now, half_life_days),
        )
        for r in conn.execute(stmt)
    ]
    hits.sort(key=lambda h: h.score, reverse=True)
    return hits[:k]


def counts(conn: Connection) -> dict[tuple[str, str], int]:
    return {
        (r.type, r.status): r.n
        for r in conn.execute(
            select(memories.c.type, memories.c.status, func.count().label("n")).group_by(
                memories.c.type, memories.c.status
            )
        )
    }
