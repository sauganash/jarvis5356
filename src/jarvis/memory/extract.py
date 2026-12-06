"""Select raw events for extraction and render them as compact records for Claude.

Data minimisation before anything leaves the machine:
  * sender addresses are reduced to display name + domain; recipients to a count;
  * quoted reply history is dropped (it duplicates older records);
  * promotions/social/forum mail is cut to a short excerpt;
  * bodies are capped (``extract_body_chars``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from email.utils import getaddresses, parseaddr
from typing import Any

from sqlalchemy import select
from sqlalchemy.engine import Connection

from jarvis.config import Settings
from jarvis.db import raw_events
from jarvis.memory.llm import escape_text

MAX_ATTEMPTS = 3
EXTRACT_KINDS = ("gmail.message", "gcal.event")
LIGHT_CATEGORIES = frozenset({"CATEGORY_PROMOTIONS", "CATEGORY_SOCIAL", "CATEGORY_FORUMS"})
_QUOTE_HEADER = re.compile(r"^On .{0,300}wrote:\s*$", re.MULTILINE)
_MANY_NEWLINES = re.compile(r"\n{3,}")


@dataclass(frozen=True)
class Record:
    event_id: int
    when: datetime | None
    from_user: bool
    xml: str


# --------------------------------------------------------------------------- selection
def select_pending(conn: Connection, *, since: datetime) -> tuple[list[Any], list[int]]:
    """Events still to extract, oldest first, plus ids to mark done without extraction
    (calendar versions superseded by a newer version of the same event, cancellations)."""
    rows = list(
        conn.execute(
            select(
                raw_events.c.id,
                raw_events.c.source,
                raw_events.c.kind,
                raw_events.c.occurred_at,
                raw_events.c.payload,
            ).where(
                raw_events.c.extracted_at.is_(None),
                raw_events.c.extract_batch_id.is_(None),
                raw_events.c.extract_attempts < MAX_ATTEMPTS,
            )
        )
    )
    skip: list[int] = []
    latest_gcal: dict[str, Any] = {}
    keep: list[Any] = []
    for r in rows:
        if r.kind not in EXTRACT_KINDS:
            skip.append(r.id)
        elif r.source == "gcal":
            key = str(r.payload.get("id"))
            prev = latest_gcal.get(key)
            if prev is None or r.id > prev.id:
                if prev is not None:
                    skip.append(prev.id)
                latest_gcal[key] = r
            else:
                skip.append(r.id)
        else:
            keep.append(r)
    keep += latest_gcal.values()
    in_window = [r for r in keep if (event_time(r) or since) >= since]
    in_window.sort(key=lambda r: (event_time(r) or datetime.min.replace(tzinfo=UTC), r.id))
    return in_window, skip


def event_time(row: Any) -> datetime | None:
    if row.source == "gcal":
        return gcal_start(row.payload) or row.occurred_at
    return row.occurred_at


def gcal_start(payload: dict[str, Any]) -> datetime | None:
    start = payload.get("start") or {}
    try:
        if start.get("dateTime"):
            return datetime.fromisoformat(str(start["dateTime"]).replace("Z", "+00:00"))
        if start.get("date"):
            return datetime.combine(
                date.fromisoformat(str(start["date"])), datetime.min.time(), UTC
            )
    except ValueError:
        return None
    return None


# --------------------------------------------------------------------------- rendering
def sender(header: str) -> str:
    """'Jane Lee <jane@compass.com>' -> 'Jane Lee (@compass.com)'. Never the full address."""
    name, addr = parseaddr(header)
    domain = addr.rsplit("@", 1)[1].lower() if "@" in addr else ""
    name = " ".join(name.split())[:120]
    if name and domain:
        return f"{name} (@{domain})"
    return name or (f"@{domain}" if domain else "unknown")


def strip_quoted(body: str) -> str:
    m = _QUOTE_HEADER.search(body)
    if m:
        body = body[: m.start()]
    lines = [ln for ln in body.splitlines() if not ln.lstrip().startswith(">")]
    return _MANY_NEWLINES.sub("\n\n", "\n".join(lines)).strip()


def _attr(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9 ._:@,/()+-]", "", value)[:200]


def render_gmail(row: Any, s: Settings) -> Record:
    p = row.payload
    labels = set(p.get("label_ids") or [])
    h = p.get("headers") or {}
    from_user = "SENT" in labels
    light = bool(labels & LIGHT_CATEGORIES)
    limit = s.extract_light_body_chars if light else s.extract_body_chars
    body = strip_quoted(str(p.get("body_text") or ""))
    if len(body) > limit:
        body = body[:limit] + " [truncated]"
    to_count = sum(1 for _, a in getaddresses([h.get("to", ""), h.get("cc", "")]) if "@" in a)
    category = next(
        (c.removeprefix("CATEGORY_").lower() for c in labels if c.startswith("CATEGORY_")), ""
    )
    when = row.occurred_at.date().isoformat() if row.occurred_at else "unknown"
    head = (
        f'<record id="{row.id}" source="email" date="{when}" from_me="{str(from_user).lower()}"'
        f' category="{_attr(category)}" mailing_list="{str(bool(h.get("list-id"))).lower()}">'
    )
    text = (
        f"From: {sender(h.get('from', ''))}\n"
        f"To: {to_count} recipient(s)\n"
        f"Subject: {' '.join(str(h.get('subject', '')).split())[:300]}\n\n{body}"
    )
    return Record(row.id, row.occurred_at, from_user, f"{head}\n{escape_text(text)}\n</record>")


def render_gcal(row: Any, s: Settings) -> Record:
    p = row.payload
    start = gcal_start(p)
    end = gcal_start({"start": p.get("end") or {}})
    when = start.date().isoformat() if start else "unknown"
    desc = strip_quoted(str(p.get("description") or ""))[: min(s.extract_body_chars, 1_500)]
    rec = p.get("recurrence") or []
    head = (
        f'<record id="{row.id}" source="calendar" date="{when}"'
        f' organizer="{"user" if p.get("organizer_self") else "other"}"'
        f' attendees="{int(p.get("attendee_count") or 0)}"'
        f' recurring="{str(bool(rec or p.get("recurring_event_id"))).lower()}">'
    )
    lines = [
        f"Title: {' '.join(str(p.get('summary', '')).split())[:300]}",
        f"Start: {start.isoformat() if start else 'unknown'}",
        f"End: {end.isoformat() if end else 'unknown'}",
    ]
    if p.get("location"):
        lines.append(f"Location: {str(p['location'])[:300]}")
    if rec:
        lines.append(f"Recurrence: {'; '.join(str(x) for x in rec)[:300]}")
    if desc:
        lines.append(f"\n{desc}")
    text = "\n".join(lines)
    return Record(
        row.id,
        start or row.occurred_at,
        bool(p.get("organizer_self")),
        f"{head}\n{escape_text(text)}\n</record>",
    )


def render(row: Any, s: Settings) -> Record:
    return render_gcal(row, s) if row.source == "gcal" else render_gmail(row, s)


# --------------------------------------------------------------------------- chunking
def chunk(records: list[Record], *, max_chars: int, max_events: int) -> list[list[Record]]:
    out: list[list[Record]] = []
    cur: list[Record] = []
    size = 0
    for r in records:
        n = len(r.xml) + 1
        if cur and (size + n > max_chars or len(cur) >= max_events):
            out.append(cur)
            cur, size = [], 0
        cur.append(r)
        size += n
    if cur:
        out.append(cur)
    return out


def lookback_start(s: Settings, now: datetime) -> datetime:
    return now - timedelta(days=s.memory_lookback_days)


# --------------------------------------------------------------------------- cost estimate
# Rough, for the confirmation prompt only. Batch prices for Sonnet 5.5 are half of
# $2 / $10 per million input / output tokens; output includes adaptive thinking.
CHARS_PER_TOKEN = 3.5
SYSTEM_TOKENS = 900
EST_OUTPUT_TOKENS_PER_REQUEST = 2_500
BATCH_INPUT_USD_PER_MTOK = 1.0
BATCH_OUTPUT_USD_PER_MTOK = 5.0


@dataclass(frozen=True)
class Estimate:
    events: int
    requests: int
    input_tokens: int
    output_tokens: int

    @property
    def usd(self) -> float:
        return (
            self.input_tokens * BATCH_INPUT_USD_PER_MTOK
            + self.output_tokens * BATCH_OUTPUT_USD_PER_MTOK
        ) / 1_000_000


def estimate(chunks: list[list[Record]]) -> Estimate:
    chars = sum(len(r.xml) for c in chunks for r in c)
    return Estimate(
        events=sum(len(c) for c in chunks),
        requests=len(chunks),
        input_tokens=int(chars / CHARS_PER_TOKEN) + SYSTEM_TOKENS * len(chunks),
        output_tokens=EST_OUTPUT_TOKENS_PER_REQUEST * len(chunks),
    )
