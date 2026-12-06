"""Cold-path pipeline: plan -> submit extraction batch -> poll -> apply -> merge -> adjudicate.

Every step is idempotent and safe to run repeatedly (from the CLI or the scheduler):
  * raw events are claimed by a batch (``extract_batch_id``) before submission, and released
    with an attempt counter if their request fails, so nothing is sent twice while in flight;
  * a batch is applied once (status submitted -> applied) inside one transaction.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from sqlalchemy import delete, select, update
from sqlalchemy.engine import Engine

from jarvis.config import Settings
from jarvis.db import advisory_xact_lock, llm_batches, memory_candidates, raw_events, utcnow
from jarvis.memory import extract, llm, merge, store
from jarvis.memory.embed import get_embedder

log = logging.getLogger(__name__)

SUBMIT_LOCK = "memory:submit"
MAX_ADJUDICATIONS_PER_BATCH = 2_000


# --------------------------------------------------------------------------- planning
@dataclass
class Plan:
    chunks: list[list[extract.Record]]
    skip_ids: list[int]
    estimate: extract.Estimate
    remaining_events: int = 0


def plan_extraction(eng: Engine, s: Settings, *, max_requests: int) -> Plan:
    with eng.connect() as conn:
        rows, skip = extract.select_pending(conn, since=extract.lookback_start(s, utcnow()))
    records = [extract.render(r, s) for r in rows]
    chunks = extract.chunk(
        records, max_chars=s.extract_request_chars, max_events=s.extract_request_events
    )
    taken = chunks[:max_requests]
    remaining = sum(len(c) for c in chunks[max_requests:])
    return Plan(taken, skip, extract.estimate(taken), remaining)


# --------------------------------------------------------------------------- submission
def submit_extraction(eng: Engine, s: Settings, client: Any, plan: Plan) -> int | None:
    """Create one extraction batch for the plan. Returns the llm_batches id (or None)."""
    with eng.begin() as conn:
        advisory_xact_lock(conn, SUBMIT_LOCK)
        if plan.skip_ids:
            conn.execute(
                update(raw_events)
                .where(raw_events.c.id.in_(plan.skip_ids))
                .values(extracted_at=utcnow())
            )
        if not plan.chunks:
            return None
        items = {f"x-{i}": [r.event_id for r in c] for i, c in enumerate(plan.chunks)}
        batch_id = conn.execute(
            llm_batches.insert()
            .values(kind="extract", status="submitted", request_count=len(items), items=items)
            .returning(llm_batches.c.id)
        ).scalar_one()
        all_ids = [i for ids in items.values() for i in ids]
        claimed = conn.execute(
            update(raw_events)
            .where(
                raw_events.c.id.in_(all_ids),
                raw_events.c.extract_batch_id.is_(None),
                raw_events.c.extracted_at.is_(None),
            )
            .values(extract_batch_id=batch_id)
        ).rowcount
        if claimed != len(all_ids):
            raise RuntimeError("events changed while planning; run again")  # rolls back
        today = date.today()
        requests = [
            llm.extract_request(cid, "\n".join(r.xml for r in c), model=s.llm_model, today=today)
            for cid, c in zip(items, plan.chunks, strict=True)
        ]
        # Inside the transaction: if the API call fails, the claim rolls back.
        batch = client.messages.batches.create(requests=requests)
        conn.execute(
            update(llm_batches)
            .where(llm_batches.c.id == batch_id)
            .values(provider_batch_id=batch.id)
        )
    log.info(
        "extraction batch submitted",
        extra={"batch_id": batch_id, "requests": len(requests), "events": len(all_ids)},
    )
    return batch_id


def submit_adjudication(eng: Engine, s: Settings, client: Any) -> int | None:
    with eng.begin() as conn:
        advisory_xact_lock(conn, SUBMIT_LOCK)
        cands = list(
            conn.execute(
                select(memory_candidates)
                .where(memory_candidates.c.state == "review")
                .order_by(memory_candidates.c.id)
                .limit(MAX_ADJUDICATIONS_PER_BATCH)
            )
        )
        if not cands:
            return None
        requests: list[dict] = []
        items: dict[str, list[int]] = {}
        for c in cands:
            neighbors = store.nearest(conn, list(c.embedding), c.type, k=5)
            if not neighbors:  # the memories it resembled were forgotten meanwhile
                merge.apply_adjudication(conn, c, None)
                continue
            cid = f"a-{c.id}"
            items[cid] = [c.id]
            requests.append(llm.adjudicate_request(cid, c, neighbors, model=s.llm_model))
        if not requests:
            return None
        batch_id = conn.execute(
            llm_batches.insert()
            .values(kind="adjudicate", status="submitted", request_count=len(items), items=items)
            .returning(llm_batches.c.id)
        ).scalar_one()
        conn.execute(
            update(memory_candidates)
            .where(memory_candidates.c.id.in_([v[0] for v in items.values()]))
            .values(state="review_submitted", review_batch_id=batch_id)
        )
        batch = client.messages.batches.create(requests=requests)
        conn.execute(
            update(llm_batches)
            .where(llm_batches.c.id == batch_id)
            .values(provider_batch_id=batch.id)
        )
    log.info("adjudication batch submitted", extra={"batch_id": batch_id, "requests": len(items)})
    return batch_id


# --------------------------------------------------------------------------- polling
@dataclass
class StepReport:
    applied_batches: list[int] = field(default_factory=list)
    still_running: int = 0
    merge: merge.MergeStats | None = None
    adjudication_batch: int | None = None
    purged_candidates: int = 0


def _add_usage(total: dict[str, int], msg: Any) -> None:
    for k, v in llm.usage_dict(msg).items():
        total[k] = total.get(k, 0) + v


def _apply_extract(eng: Engine, row: Any, results: list[Any]) -> None:
    items: dict[str, list[int]] = row.items
    usage: dict[str, int] = {}
    outcome: Counter[str] = Counter()
    staged: list[tuple[list[int], llm.ExtractedMemory]] = []
    done_ids: list[int] = []
    failed_ids: list[int] = []

    for res in results:
        ids = items.get(res.custom_id)
        if ids is None:
            outcome["unknown_id"] += 1
            continue
        if res.result.type != "succeeded":
            outcome[res.result.type] += 1
            failed_ids += ids
            continue
        msg = res.result.message
        _add_usage(usage, msg)
        try:
            parsed = llm.parse_output(msg, llm.ExtractionResult)
        except llm.OutputError as exc:
            outcome[f"unusable:{exc}"[:60]] += 1
            failed_ids += ids
            continue
        outcome["succeeded"] += 1
        done_ids += ids
        allowed = set(ids)
        for m in parsed.memories:
            cited = [i for i in m.source_record_ids if i in allowed]
            if cited:  # drop memories citing records that were not in this request
                staged.append((cited, m))
            else:
                outcome["dropped_uncited"] += 1
    missing = set(items) - {r.custom_id for r in results}
    for cid in missing:
        failed_ids += items[cid]
        outcome["missing"] += 1

    embeddings = get_embedder().passages([m.text for _, m in staged])
    with eng.begin() as conn:
        fresh = conn.execute(
            select(llm_batches.c.status).where(llm_batches.c.id == row.id).with_for_update()
        ).scalar_one()
        if fresh != "submitted":
            return  # applied concurrently
        ev = {
            r.id: r
            for r in conn.execute(
                select(raw_events.c.id, raw_events.c.occurred_at, raw_events.c.payload).where(
                    raw_events.c.id.in_(done_ids or [-1])
                )
            )
        }
        for (cited, m), emb in zip(staged, embeddings, strict=True):
            times = [ev[i].occurred_at for i in cited if i in ev and ev[i].occurred_at]
            from_user = any(
                "SENT" in (ev[i].payload.get("label_ids") or []) for i in cited if i in ev
            )
            conn.execute(
                memory_candidates.insert().values(
                    batch_id=row.id,
                    type=m.type,
                    text=m.text,
                    about=m.about or None,
                    confidence=m.confidence,
                    event_date=(
                        datetime.combine(m.event_date, time.min, UTC) if m.event_date else None
                    ),
                    evidence_at=max(times) if times else None,
                    source_event_ids=cited,
                    from_user=from_user,
                    embedding=emb,
                )
            )
        if done_ids:
            conn.execute(
                update(raw_events)
                .where(raw_events.c.id.in_(done_ids))
                .values(extracted_at=utcnow(), extract_batch_id=None)
            )
        if failed_ids:
            conn.execute(
                update(raw_events)
                .where(raw_events.c.id.in_(failed_ids))
                .values(
                    extract_batch_id=None,
                    extract_attempts=raw_events.c.extract_attempts + 1,
                )
            )
        conn.execute(
            update(llm_batches)
            .where(llm_batches.c.id == row.id)
            .values(
                status="applied",
                applied_at=utcnow(),
                usage=usage,
                result_counts=dict(outcome) | {"candidates": len(staged)},
            )
        )
    log.info(
        "extraction batch applied",
        extra={"batch_id": row.id, "candidates": len(staged), **usage},
    )


def _apply_adjudicate(eng: Engine, row: Any, results: list[Any]) -> None:
    items: dict[str, list[int]] = row.items
    usage: dict[str, int] = {}
    outcome: Counter[str] = Counter()
    decisions: dict[int, llm.Adjudication | None] = {v[0]: None for v in items.values()}
    for res in results:
        ids = items.get(res.custom_id)
        if not ids:
            continue
        if res.result.type != "succeeded":
            outcome[res.result.type] += 1
            continue
        _add_usage(usage, res.result.message)
        try:
            decisions[ids[0]] = llm.parse_output(res.result.message, llm.Adjudication)
        except llm.OutputError:
            outcome["unusable"] += 1

    with eng.begin() as conn:
        fresh = conn.execute(
            select(llm_batches.c.status).where(llm_batches.c.id == row.id).with_for_update()
        ).scalar_one()
        if fresh != "submitted":
            return
        cands = {
            c.id: c
            for c in conn.execute(
                select(memory_candidates).where(
                    memory_candidates.c.id.in_(list(decisions)),
                    memory_candidates.c.state == "review_submitted",
                )
            )
        }
        for cid, decision in decisions.items():
            if cid in cands:
                outcome[merge.apply_adjudication(conn, cands[cid], decision)] += 1
        conn.execute(
            update(llm_batches)
            .where(llm_batches.c.id == row.id)
            .values(status="applied", applied_at=utcnow(), usage=usage, result_counts=dict(outcome))
        )
    log.info("adjudication batch applied", extra={"batch_id": row.id, **usage})


def poll_batches(eng: Engine, client: Any) -> tuple[list[int], int]:
    with eng.connect() as conn:
        open_rows = list(
            conn.execute(
                select(llm_batches)
                .where(
                    llm_batches.c.status == "submitted",
                    llm_batches.c.provider_batch_id.is_not(None),
                )
                .order_by(llm_batches.c.id)
            )
        )
    applied: list[int] = []
    running = 0
    for row in open_rows:
        batch = client.messages.batches.retrieve(row.provider_batch_id)
        if batch.processing_status != "ended":
            running += 1
            continue
        results = list(client.messages.batches.results(row.provider_batch_id))
        if row.kind == "extract":
            _apply_extract(eng, row, results)
        else:
            _apply_adjudicate(eng, row, results)
        applied.append(row.id)
    return applied, running


def purge_candidates(eng: Engine, s: Settings) -> int:
    cutoff = utcnow() - timedelta(days=s.candidate_retention_days)
    with eng.begin() as conn:
        return conn.execute(
            delete(memory_candidates).where(
                memory_candidates.c.resolved_at.is_not(None),
                memory_candidates.c.resolved_at < cutoff,
            )
        ).rowcount


def step(eng: Engine, s: Settings, client: Any, *, submit_followups: bool = True) -> StepReport:
    """Poll and apply finished batches, merge new candidates, send ambiguous ones to Claude."""
    rep = StepReport()
    rep.applied_batches, rep.still_running = poll_batches(eng, client)
    rep.merge = merge.merge_new_candidates(
        eng, duplicate=s.merge_duplicate_similarity, review=s.merge_review_similarity
    )
    if submit_followups:
        rep.adjudication_batch = submit_adjudication(eng, s, client)
    rep.purged_candidates = purge_candidates(eng, s)
    return rep
