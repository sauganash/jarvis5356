"""Deterministic policy: what happens to each action Claude proposes.

This is the trust boundary of the hot path. Claude's output is a suggestion; only code
here can mark an action ``approved`` (executed without asking), and only when:
  * it cites a procedural memory (standing rule) that the user confirmed (status active),
  * Claude's confidence is at least ``agent_auto_min_confidence``,
  * it does not overlap another event already on the calendar,
  * the daily auto-action cap is not reached.
Everything else valid becomes ``proposed`` (the user approves or rejects it), and invalid
or duplicate actions are ``skipped`` with a note.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from jarvis.agent.reason import ProposedEvent

MAX_DURATION = timedelta(hours=12)
MAX_AHEAD = timedelta(days=365)
MIN_LEAD = timedelta(minutes=30)  # too close to start: nothing useful to add
_WORD = re.compile(r"[a-z0-9]+")


@dataclass(frozen=True)
class CalEvent:
    """An event already on the user's calendar (from synced raw events)."""

    title: str
    start: datetime
    end: datetime


@dataclass(frozen=True)
class PriorAction:
    title: str
    start: datetime
    status: str


@dataclass(frozen=True)
class Rule:
    id: int
    type: str
    status: str


@dataclass
class Verdict:
    status: str  # approved | proposed | skipped
    notes: list[str] = field(default_factory=list)
    start: datetime | None = None
    end: datetime | None = None
    reminders: list[int] = field(default_factory=list)


def _words(text: str) -> set[str]:
    return set(_WORD.findall(text.lower())) - {"the", "a", "an", "at", "of", "and", "open", "house"}


def same_thing(a: str, b: str) -> bool:
    """Titles that share most of their distinctive words (an address, a name)."""
    wa, wb = _words(a), _words(b)
    if not wa or not wb:
        return a.strip().lower() == b.strip().lower()
    return len(wa & wb) / min(len(wa), len(wb)) >= 0.6


def overlaps(a_start: datetime, a_end: datetime, b_start: datetime, b_end: datetime) -> bool:
    return a_start < b_end and b_start < a_end


def evaluate(
    act: ProposedEvent,
    *,
    tz: ZoneInfo,
    now: datetime,
    calendar: list[CalEvent],
    prior: list[PriorAction],
    rule: Rule | None,
    auto_min_confidence: float,
    auto_left_today: int,
    default_reminders: list[int],
) -> Verdict:
    start = datetime.fromisoformat(act.start).replace(tzinfo=tz)
    end = datetime.fromisoformat(act.end).replace(tzinfo=tz)
    reminders = sorted({m for m in act.reminder_minutes if 0 <= m <= 40_320})[:5]
    v = Verdict("proposed", start=start, end=end, reminders=reminders or default_reminders)

    if end <= start or end - start > MAX_DURATION:
        return Verdict("skipped", ["invalid_times"])
    if start < now + MIN_LEAD:
        return Verdict("skipped", ["in_the_past"])
    if start > now + MAX_AHEAD:
        return Verdict("skipped", ["too_far_ahead"])
    for p in prior:
        if (
            p.status not in ("rejected", "skipped", "failed")
            and abs(p.start - start) <= timedelta(minutes=30)
            and same_thing(p.title, act.title)
        ):
            return Verdict("skipped", ["duplicate_action"])
    busy = [c for c in calendar if overlaps(start, end, c.start, c.end)]
    if any(same_thing(c.title, act.title) for c in busy):
        return Verdict("skipped", ["already_on_calendar"])

    # --- auto-approval: every condition must hold ---------------------------------
    if rule is None:
        v.notes.append("no_rule")
    elif rule.type != "procedural" or rule.status != "active":
        v.notes.append("rule_not_confirmed")
    if act.confidence < auto_min_confidence:
        v.notes.append("low_confidence")
    if busy:
        v.notes.append("conflict")
    if auto_left_today <= 0:
        v.notes.append("daily_cap")
    if not v.notes:
        v.status = "approved"
        v.notes.append("auto_rule")
    return v
