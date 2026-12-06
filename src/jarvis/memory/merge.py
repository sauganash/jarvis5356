"""Merge extracted candidates into long-term memory.

For each new candidate, find the closest live memory of the same type:
  * similarity >= duplicate threshold -> reinforce it (more evidence, fresher, no LLM call)
  * similarity >= review threshold    -> ambiguous: Claude decides (adjudication batch)
  * otherwise                         -> store as a new memory
Candidates are processed oldest evidence first, so later evidence lands on top.
"""

from __future__ import annotations

import logging
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any, Literal

from sqlalchemy import select, update
from sqlalchemy.engine import Connection, Engine

from jarvis.db import advisory_xact_lock, memory_candidates, utcnow
from jarvis.memory import store
from jarvis.memory.llm import Adjudication

log = logging.getLogger(__name__)

LOCK = "memory:merge"
PAGE = 200

Route = Literal["duplicate", "review", "new"]


def route(similarity: float | None, *, duplicate: float, review: float) -> Route:
    if similarity is None:
        return "new"
    if similarity >= duplicate:
        return "duplicate"
    if similarity >= review:
        return "review"
    return "new"


@dataclass
class MergeStats:
    reinforced: int = 0
    inserted: int = 0
    review: int = 0


def _resolve(conn: Connection, cand_id: int, state: str, memory_id: int | None) -> None:
    conn.execute(
        update(memory_candidates)
        .where(memory_candidates.c.id == cand_id)
        .values(
            state=state,
            memory_id=memory_id,
            resolved_at=None if state in ("review", "review_submitted") else utcnow(),
        )
    )


def _insert_from(conn: Connection, c: Any, text: str | None = None) -> int:
    return store.insert_memory(
        conn,
        mem_type=c.type,
        text=text or c.text,
        about=c.about,
        confidence=c.confidence,
        embedding=list(c.embedding),
        source_event_ids=list(c.source_event_ids),
        evidence_at=c.evidence_at,
        attrs={"event_date": c.event_date.date().isoformat()} if c.event_date else {},
    )


def merge_new_candidates(eng: Engine, *, duplicate: float, review: float) -> MergeStats:
    stats = MergeStats()
    while True:
        with eng.begin() as conn:
            advisory_xact_lock(conn, LOCK)
            cands = list(
                conn.execute(
                    select(memory_candidates)
                    .where(memory_candidates.c.state == "new")
                    .order_by(
                        memory_candidates.c.evidence_at.asc().nulls_first(), memory_candidates.c.id
                    )
                    .limit(PAGE)
                )
            )
            for c in cands:
                nb = store.nearest(conn, list(c.embedding), c.type, k=1)
                top = nb[0] if nb else None
                r = route(top.similarity if top else None, duplicate=duplicate, review=review)
                if r == "duplicate" and top is not None:
                    store.reinforce(
                        conn,
                        top.id,
                        confidence=c.confidence,
                        source_event_ids=list(c.source_event_ids),
                        evidence_at=c.evidence_at,
                    )
                    _resolve(conn, c.id, "merged", top.id)
                    stats.reinforced += 1
                elif r == "review":
                    _resolve(conn, c.id, "review", None)
                    stats.review += 1
                else:
                    _resolve(conn, c.id, "inserted", _insert_from(conn, c))
                    stats.inserted += 1
        if len(cands) < PAGE:
            break
    log.info("memory merge", extra=stats.__dict__)
    return stats


def _recheck(
    conn: Connection, cand: Any, seen: Collection[int], *, duplicate: float, review: float
) -> str | None:
    """Before storing a candidate as distinct, compare it with live memories Claude did not
    see: siblings reviewed in the same batch may have been stored, or have replaced the
    target, since the request was built. Returns the outcome if it was handled here."""
    nb = store.nearest(conn, list(cand.embedding), cand.type, k=1)
    if not nb or nb[0].id in seen:
        return None
    top = nb[0]
    r = route(top.similarity, duplicate=duplicate, review=review)
    if r == "duplicate":
        store.reinforce(
            conn,
            top.id,
            confidence=cand.confidence,
            source_event_ids=list(cand.source_event_ids),
            evidence_at=cand.evidence_at,
        )
        _resolve(conn, cand.id, "merged", top.id)
        return "duplicate"
    if r == "review":
        _resolve(conn, cand.id, "review", None)  # next round shows Claude the new neighbour
        return "requeued"
    return None


def apply_adjudication(
    conn: Connection,
    cand: Any,
    decision: Adjudication | None,
    *,
    seen: Collection[int],
    duplicate: float,
    review: float,
) -> str:
    """Apply Claude's decision for one candidate. ``seen`` holds the memory ids Claude was
    shown. ``None`` (unusable answer) -> keep both, which loses nothing."""
    advisory_xact_lock(conn, LOCK)
    target = (
        store.get(conn, decision.target_memory_id)
        if decision and decision.target_memory_id
        else None
    )
    live_target = target is not None and target.status in store.LIVE and target.type == cand.type

    if decision and decision.decision == "duplicate" and live_target:
        store.reinforce(
            conn,
            target.id,
            confidence=cand.confidence,
            source_event_ids=list(cand.source_event_ids),
            evidence_at=cand.evidence_at,
        )
        _resolve(conn, cand.id, "merged", target.id)
        return "duplicate"

    if decision and decision.decision == "update" and live_target:
        if target.user_edited:
            # Never silently overwrite what the user wrote; keep both for them to review.
            _resolve(conn, cand.id, "inserted", _insert_from(conn, cand))
            return "distinct"
        text = " ".join((decision.merged_text or cand.text).split())
        from jarvis.memory.embed import get_embedder

        emb = get_embedder().passages([text])[0] if text != cand.text else list(cand.embedding)
        new_id = store.insert_memory(
            conn,
            mem_type=cand.type,
            text=text,
            about=cand.about,
            confidence=max(cand.confidence, min(target.confidence, 0.95)),
            embedding=emb,
            source_event_ids=list(target.source_event_ids) + list(cand.source_event_ids),
            evidence_at=max(filter(None, [cand.evidence_at, target.last_confirmed_at])),
            # an update to a confirmed rule is a new rule: it needs confirming again
            status=store.initial_status(cand.type),
        )
        store.supersede(conn, target.id, new_id)
        _resolve(conn, cand.id, "inserted", new_id)
        return "update"

    handled = _recheck(conn, cand, seen, duplicate=duplicate, review=review)
    if handled:
        return handled
    _resolve(conn, cand.id, "inserted", _insert_from(conn, cand))
    return "distinct"
