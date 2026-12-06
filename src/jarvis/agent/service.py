"""Hot path: react to each newly ingested event.

  ingested event -> skip checks -> local gate (similarity to goals and rules, free)
    -> recall memories -> Claude proposes -> policy decides -> actions stored
    -> approved actions executed after the transaction commits

Each raw event gets exactly one ``agent_runs`` row (unique), committed together with the
stream offset, so redelivery never asks Claude twice or creates duplicate actions.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.engine import Connection, Engine

from jarvis.agent import actions as act_mod
from jarvis.agent import policy, reason
from jarvis.config import Settings, get_settings
from jarvis.db import agent_actions, agent_runs, memories, raw_events, utcnow
from jarvis.memory import extract, llm, store
from jarvis.signals import IngestedEvent

log = logging.getLogger(__name__)

GATE_TYPES = ("goal", "procedural")
RECALL_K = 12
MAX_GATE_TEXT = 2_000


@dataclass
class Outcome:
    status: str
    reason: str | None = None
    gate_score: float | None = None
    actions: int = 0
    approved: int = 0
    summary: str | None = None  # Claude's explanation (user content: shown, never logged)
    usage: dict[str, int] | None = None


# --------------------------------------------------------------------------- helpers
def agent_settings(s: Settings) -> Settings:
    """Promotional mail (where open-house alerts usually land) gets the full body here."""
    return s.model_copy(update={"extract_light_body_chars": s.extract_body_chars})


def record_text(xml: str) -> str:
    """The record's inner text, for embedding."""
    start = xml.find(">") + 1
    end = xml.rfind("</record>")
    return xml[start : end if end > 0 else None][:MAX_GATE_TEXT]


def skip_reason(row: Any, now: datetime, max_age: timedelta) -> str | None:
    if row.kind != "gmail.message":
        # Calendar events are already on the calendar, and adding events is the only
        # action so far; they matter to the agent only as feedback (see process_event).
        return "kind"
    labels = set(row.payload.get("label_ids") or [])
    if labels & {"SENT", "DRAFT", "SPAM", "TRASH"}:
        return "label"
    if row.occurred_at is not None and row.occurred_at < now - max_age:
        return "too_old"
    return None


def gate_score(conn: Connection, embedding: list[float]) -> tuple[float, list[int]]:
    """Highest similarity to an active goal or confirmed rule (no LLM, no cost)."""
    best = 0.0
    ids: list[int] = []
    for t in GATE_TYPES:
        for n in store.nearest(conn, embedding, t, k=3):
            if n.status != "active":
                continue
            ids.append(n.id)
            best = max(best, float(n.similarity))
    return best, ids


def recall(conn: Connection, embedding: list[float], s: Settings) -> list[reason.MemoryLine]:
    """Relevant memories plus every active goal and rule (there are few)."""
    hits = store.search(
        conn, embedding, half_life_days=s.memory_half_life_days, k=RECALL_K, include_pending=True
    )
    lines = {
        h.id: reason.MemoryLine(h.id, h.type, h.status, h.text, h.last_confirmed_at.date())
        for h in hits
    }
    for r in conn.execute(
        select(
            memories.c.id,
            memories.c.type,
            memories.c.status,
            memories.c.text,
            memories.c.last_confirmed_at,
        )
        .where(memories.c.type.in_(GATE_TYPES), memories.c.status.in_(store.LIVE))
        .order_by(memories.c.last_confirmed_at.desc())
        .limit(30)
    ):
        lines.setdefault(
            r.id, reason.MemoryLine(r.id, r.type, r.status, r.text, r.last_confirmed_at.date())
        )
    return list(lines.values())


def calendar_events(conn: Connection, start: datetime, end: datetime) -> list[policy.CalEvent]:
    """Events on the user's calendar in [start, end), from the latest synced version of
    each event. Read locally: no API call needed."""
    latest: dict[str, Any] = {}
    for r in conn.execute(
        select(raw_events.c.id, raw_events.c.kind, raw_events.c.payload)
        .where(raw_events.c.source == "gcal")
        .order_by(raw_events.c.id)
    ):
        latest[str(r.payload.get("id"))] = r
    out: list[policy.CalEvent] = []
    for r in latest.values():
        if r.kind != "gcal.event":
            continue
        s = extract.gcal_start(r.payload)
        e = extract.gcal_start({"start": r.payload.get("end") or {}})
        if s and e and policy.overlaps(s, e, start, end):
            out.append(policy.CalEvent(str(r.payload.get("summary") or ""), s, e))
    return out


def prior_actions(conn: Connection, start: datetime, end: datetime) -> list[policy.PriorAction]:
    return [
        policy.PriorAction(str(r.params.get("title", "")), r.starts_at, r.status)
        for r in conn.execute(
            select(agent_actions.c.params, agent_actions.c.starts_at, agent_actions.c.status).where(
                agent_actions.c.starts_at >= start, agent_actions.c.starts_at < end
            )
        )
    ]


def auto_left_today(conn: Connection, cap: int, now: datetime) -> int:
    used = conn.execute(
        select(func.count())
        .select_from(agent_actions)
        .where(
            agent_actions.c.created_at >= now - timedelta(days=1),
            agent_actions.c.policy_notes.any("auto_rule"),
        )
    ).scalar_one()
    return max(cap - int(used), 0)


def _run(conn: Connection, raw_event_id: int, o: Outcome, **extra: Any) -> int:
    return conn.execute(
        agent_runs.insert()
        .values(
            raw_event_id=raw_event_id,
            status=o.status,
            reason=o.reason,
            gate_score=o.gate_score,
            **extra,
        )
        .returning(agent_runs.c.id)
    ).scalar_one()


# --------------------------------------------------------------------------- the step
def process_event(
    conn: Connection,
    raw_event_id: int,
    *,
    s: Settings,
    client_factory: Any,
    embed_query: Any,
    embed_passage: Any,
    now: datetime | None = None,
    force: bool = False,
    dry_run: bool = False,
) -> Outcome:
    """Handle one raw event inside the caller's transaction. ``force`` ignores age and
    gate (for ``jarvis agent try``); ``dry_run`` stores nothing."""
    now = now or utcnow()
    if (
        not dry_run
        and conn.execute(
            select(agent_runs.c.id).where(agent_runs.c.raw_event_id == raw_event_id)
        ).first()
    ):
        return Outcome("duplicate")
    row = conn.execute(
        select(
            raw_events.c.id,
            raw_events.c.source,
            raw_events.c.kind,
            raw_events.c.occurred_at,
            raw_events.c.payload,
        ).where(raw_events.c.id == raw_event_id)
    ).one_or_none()
    if row is None:
        return Outcome("missing")

    def done(o: Outcome, **extra: Any) -> Outcome:
        if not dry_run:
            _run(conn, raw_event_id, o, **extra)
        return o

    # A calendar event Jarvis created: never react; a deletion is feedback.
    own = row.payload.get("jarvis_action") if row.source == "gcal" else None
    if own:
        if row.kind == "gcal.event.cancelled" and str(own).isdigit() and not dry_run:
            act_mod.note_removed(conn, int(own), raw_event_id, embed_passage)
        return done(Outcome("own_event"))

    why = skip_reason(row, now, timedelta(hours=s.agent_max_age_hours))
    if why and not (force and why == "too_old"):
        return done(Outcome("skipped", why))

    a_settings = agent_settings(s)
    rec = extract.render(row, a_settings)
    q = embed_query(record_text(rec.xml))
    score, gate_ids = gate_score(conn, q)
    if score < s.agent_gate_similarity and not force:
        return done(Outcome("gated_out", "below_threshold", score), memory_ids=gate_ids)

    tz = ZoneInfo(s.user_timezone)
    mems = recall(conn, q, s)
    req = reason.request(
        model=s.llm_model,
        record_xml=rec.xml,
        memories=mems,
        now_local=now.astimezone(tz),
        tz_name=s.user_timezone,
        default_reminders=s.reminder_minutes,
    )
    msg = client_factory().messages.create(**req)
    usage = llm.usage_dict(msg)
    try:
        decision = llm.parse_output(msg, reason.Decision)
    except llm.OutputError as exc:
        log.warning("agent output unusable", extra={"raw_event_id": raw_event_id, "why": str(exc)})
        return done(Outcome("error", "unusable_output", score), usage=usage)

    known = {m.id for m in mems}
    rules = {
        r.id: policy.Rule(r.id, r.type, r.status)
        for r in conn.execute(
            select(memories.c.id, memories.c.type, memories.c.status).where(
                memories.c.id.in_([a.rule_memory_id for a in decision.actions if a.rule_memory_id])
            )
        )
    }
    out = Outcome("decided", "relevant" if decision.relevant else "not_relevant", score)
    out.summary, out.usage = decision.summary, usage
    left = auto_left_today(conn, s.agent_max_auto_per_day, now)
    staged: list[dict[str, Any]] = []
    for a in decision.actions:
        rule = rules.get(a.rule_memory_id) if a.rule_memory_id in known else None
        window_start = datetime.fromisoformat(a.start).replace(tzinfo=tz) - timedelta(hours=12)
        window_end = window_start + timedelta(hours=36)
        v = policy.evaluate(
            a,
            tz=tz,
            now=now,
            calendar=calendar_events(conn, window_start, window_end),
            prior=prior_actions(conn, window_start, window_end)
            + [
                policy.PriorAction(x["params"]["title"], x["starts_at"], x["status"])
                for x in staged
                if x["starts_at"] is not None
            ],
            rule=rule,
            auto_min_confidence=s.agent_auto_min_confidence,
            auto_left_today=left,
            default_reminders=s.reminder_minutes,
        )
        if v.status == "approved":
            left -= 1
            out.approved += 1
        params = {
            "title": a.title,
            "start": v.start.isoformat() if v.start else a.start,
            "end": v.end.isoformat() if v.end else a.end,
            "time_zone": s.user_timezone,
            "location": a.location,
            "notes": a.notes,
            "reminders": v.reminders,
        }
        staged.append(
            {
                "kind": "calendar.add_event",
                "params": params,
                "status": v.status,
                "policy_notes": v.notes,
                "rule_memory_id": rule.id if rule else None,
                "memory_ids": [i for i in a.supporting_memory_ids if i in known],
                "confidence": a.confidence,
                "reasoning": decision.summary,
                "starts_at": v.start,
                "decided_at": now if v.status == "approved" else None,
            }
        )
    out.actions = len(staged)
    if dry_run:
        out.reason = f"{out.reason}; would stage: " + ", ".join(
            f"{x['status']}({'/'.join(x['policy_notes'])})" for x in staged
        )
        return out
    run_id = _run(
        conn,
        raw_event_id,
        out,
        memory_ids=sorted(known),
        summary=decision.summary,
        usage=usage,
    )
    for x in staged:
        conn.execute(agent_actions.insert().values(run_id=run_id, raw_event_id=raw_event_id, **x))
    log.info(
        "agent decided",
        extra={
            "raw_event_id": raw_event_id,
            "gate_score": round(score, 3),
            "actions": out.actions,
            "approved": out.approved,
            **usage,
        },
    )
    return out


def handle_ingested(conn: Connection, msg: IngestedEvent, **deps: Any) -> None:
    process_event(conn, msg.raw_event_id, **deps)


# --------------------------------------------------------------------------- the service
def deps(s: Settings) -> dict[str, Any]:
    from jarvis.memory.embed import get_embedder

    emb = get_embedder()
    return {
        "s": s,
        "client_factory": functools.cache(llm.client),
        "embed_query": emb.query,
        "embed_passage": lambda t: emb.passages([t])[0],
    }


async def run_agent() -> None:
    from jarvis.db import engine
    from jarvis.google import calendar_service, load_credentials
    from jarvis.mq import STREAM_INGESTED
    from jarvis.mq.consumer import run_stream_consumer

    s = get_settings()
    eng = engine("app")
    creds = load_credentials()

    def _calendar() -> Any:
        return calendar_service(creds)

    async def _execute() -> None:
        await asyncio.to_thread(act_mod.execute_approved, eng, _calendar, s.gcal_calendar_id)

    await _execute()  # anything approved while the agent was down
    await run_stream_consumer(
        eng,
        user="agent",
        consumer="agent",
        stream=STREAM_INGESTED,
        handler=functools.partial(handle_ingested, **deps(s)),
        max_attempts=s.consumer_max_attempts,
        after_commit=_execute,
        message_model=IngestedEvent,
    )


def try_event(eng: Engine, raw_event_id: int, *, dry_run: bool) -> Outcome:
    """Run the hot path on one stored event, ignoring its age and the gate."""
    s = get_settings()
    with eng.begin() as conn:
        if not dry_run:
            conn.execute(agent_runs.delete().where(agent_runs.c.raw_event_id == raw_event_id))
        return process_event(conn, raw_event_id, force=True, dry_run=dry_run, **deps(s))
