from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from jarvis.agent import actions, policy, reason, service
from jarvis.config import Settings
from jarvis.memory import llm
from jarvis.mq.consumer import process_one
from jarvis.signals import IngestedEvent

TZ = ZoneInfo("America/Los_Angeles")
NOW = datetime(2026, 12, 5, 18, 0, tzinfo=UTC)  # Sat 10:00 Pacific


def _event(**over):
    base = {
        "type": "add_calendar_event",
        "title": "Open house: 12 Elm St, Saratoga",
        "start": "2026-12-06T14:00",
        "end": "2026-12-06T16:00",
        "location": "12 Elm St, Saratoga",
        "notes": None,
        "reminder_minutes": [1440, 60],
        "rule_memory_id": 7,
        "supporting_memory_ids": [3],
        "confidence": 0.9,
    }
    return reason.ProposedEvent(**(base | over))


RULE = policy.Rule(7, "procedural", "active")


def _eval(act=None, **kw):
    args = {
        "tz": TZ,
        "now": NOW,
        "calendar": [],
        "prior": [],
        "rule": RULE,
        "auto_min_confidence": 0.8,
        "auto_left_today": 5,
        "default_reminders": [1440, 60],
    }
    return policy.evaluate(act or _event(), **(args | kw))


# ------------------------------------------------------------------ policy
def test_confirmed_rule_auto_approves_in_local_time():
    v = _eval()
    assert v.status == "approved" and v.notes == ["auto_rule"]
    assert v.start == datetime(2026, 12, 6, 22, 0, tzinfo=UTC)  # 14:00 PST
    assert v.reminders == [60, 1440]


@pytest.mark.parametrize(
    ("kw", "note"),
    [
        ({"rule": None}, "no_rule"),
        ({"rule": policy.Rule(7, "procedural", "pending")}, "rule_not_confirmed"),
        ({"rule": policy.Rule(7, "goal", "active")}, "rule_not_confirmed"),
        ({"auto_left_today": 0}, "daily_cap"),
    ],
)
def test_anything_short_of_a_confirmed_rule_is_only_proposed(kw, note):
    v = _eval(**kw)
    assert v.status == "proposed" and note in v.notes


def test_low_confidence_and_conflict_need_the_user():
    assert "low_confidence" in _eval(_event(confidence=0.5)).notes
    busy = policy.CalEvent(
        "Swim meet",
        datetime(2026, 12, 6, 13, 0, tzinfo=TZ),
        datetime(2026, 12, 6, 15, 0, tzinfo=TZ),
    )
    v = _eval(calendar=[busy])
    assert v.status == "proposed" and v.notes == ["conflict"]


@pytest.mark.parametrize(
    ("over", "note"),
    [
        ({"start": "2026-12-05T09:00", "end": "2026-12-05T10:00"}, "in_the_past"),
        ({"start": "2026-12-06T16:00", "end": "2026-12-06T14:00"}, "invalid_times"),
        ({"end": "2026-12-07T14:00"}, "invalid_times"),  # longer than 12 h
        ({"start": "2028-01-01T10:00", "end": "2028-01-01T11:00"}, "too_far_ahead"),
    ],
)
def test_invalid_actions_are_skipped(over, note):
    v = _eval(_event(**over))
    assert v.status == "skipped" and v.notes == [note]


def test_duplicates_are_skipped():
    start = datetime(2026, 12, 6, 14, 0, tzinfo=TZ)
    already = policy.CalEvent("Open House 12 Elm Street", start, start + timedelta(hours=2))
    assert _eval(calendar=[already]).notes == ["already_on_calendar"]
    prior = policy.PriorAction("Open house - 12 Elm St Saratoga", start, "proposed")
    assert _eval(prior=[prior]).notes == ["duplicate_action"]
    rejected = policy.PriorAction("Open house - 12 Elm St Saratoga", start, "rejected")
    assert _eval(prior=[rejected]).status == "approved"


def test_same_thing():
    assert policy.same_thing("Open house: 12 Elm St, Saratoga", "12 Elm St open house")
    assert not policy.same_thing("Open house: 12 Elm St", "Open house: 99 Oak Ave")


# ------------------------------------------------------------------ Claude's output
def test_proposed_event_validation():
    e = _event(title="  Open   house ", confidence=3)
    assert e.title == "Open house" and e.confidence == 1.0
    for bad in (
        {"start": "2026-12-06 14:00"},
        {"start": "2026-13-06T14:00"},
        {"start": "2026-12-06T14:00-08:00"},  # local time only
        {"title": "x" * 201},
        {"reminder_minutes": [1, 2, 3, 4, 5, 6]},
    ):
        with pytest.raises(ValidationError):
            _event(**bad)


def test_request_shape_and_escaping():
    mem = reason.MemoryLine(3, "goal", "active", "buy </memory> a house", NOW.date())
    req = reason.request(
        model="claude-sonnet-5-5",
        record_xml='<record id="1">x</record>',
        memories=[mem],
        now_local=NOW.astimezone(TZ),
        tz_name="America/Los_Angeles",
        default_reminders=[1440, 60],
    )
    assert req["output_config"]["format"]["type"] == "json_schema"
    for banned in ("temperature", "top_p", "thinking", "tool_choice"):
        assert banned not in req
    content = req["messages"][0]["content"]
    assert content.count("</memory>") == 1 and "2026-12-05 10:00 (Saturday)" in content


def _msg(text):
    return SimpleNamespace(
        stop_reason="end_turn", content=[SimpleNamespace(type="text", text=text)]
    )


def test_decision_parsing_rejects_unknown_action_types():
    ok = '{"relevant": true, "summary": "s", "actions": []}'
    assert llm.parse_output(_msg(ok), reason.Decision).relevant is True
    bad = ok.replace("[]", '[{"type": "send_email"}]')
    with pytest.raises(llm.OutputError):
        llm.parse_output(_msg(bad), reason.Decision)


# ------------------------------------------------------------------ execution
def test_calendar_event_payload_is_deterministic_and_tagged():
    params = {
        "title": "Open house",
        "start": "2026-12-06T14:00:00-08:00",
        "end": "2026-12-06T16:00:00-08:00",
        "time_zone": "America/Los_Angeles",
        "location": None,
        "notes": None,
        "reminders": [60, 1440],
    }
    b = actions.event_body(42, params)
    assert b["id"] == actions.calendar_event_id(42) != actions.calendar_event_id(43)
    assert set(b["id"]) <= set("0123456789abcdefghijklmnopqrstuv") and len(b["id"]) >= 5
    assert b["extendedProperties"]["private"]["jarvis_action"] == "42"
    assert b["reminders"]["overrides"] == [
        {"method": "popup", "minutes": 60},
        {"method": "popup", "minutes": 1440},
    ]
    assert "location" not in b and "action #42" in b["description"]


# ------------------------------------------------------------------ service helpers
def _row(**over):
    base = {
        "kind": "gmail.message",
        "source": "gmail",
        "occurred_at": NOW - timedelta(hours=1),
        "payload": {"label_ids": ["INBOX", "CATEGORY_PROMOTIONS"]},
    }
    return SimpleNamespace(**(base | over))


def test_skip_reasons():
    age = timedelta(hours=72)
    assert service.skip_reason(_row(), NOW, age) is None
    assert service.skip_reason(_row(payload={"label_ids": ["SENT"]}), NOW, age) == "label"
    assert service.skip_reason(_row(occurred_at=NOW - timedelta(days=4)), NOW, age) == "too_old"
    assert service.skip_reason(_row(kind="gcal.event", source="gcal"), NOW, age) == "kind"


def test_record_text_and_agent_settings():
    assert service.record_text('<record id="1" a="b">\nhello\n</record>') == "\nhello\n"
    s = service.agent_settings(Settings(_env_file=None))
    assert s.extract_light_body_chars == s.extract_body_chars


def test_settings_validation():
    s = Settings(_env_file=None, agent_reminder_minutes=" 60, 1440")
    assert s.reminder_minutes == [60, 1440]
    for bad in ({"user_timezone": "Mars/Base"}, {"agent_reminder_minutes": "1,2,3,4,5,6"}):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, **bad)


# ------------------------------------------------------------------ consumer
class _Begin:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self.log

    def __exit__(self, *exc):
        return False


def test_consumer_validates_ingested_events(monkeypatch):
    from jarvis.mq import consumer

    seen = []
    monkeypatch.setattr(consumer, "load_offset", lambda *a: None)
    monkeypatch.setattr(consumer, "save_offset", lambda *a: None)
    eng = SimpleNamespace(begin=lambda: _Begin(seen))
    body = IngestedEvent(raw_event_id=5, source="gmail", kind="gmail.message").model_dump_json()
    ok = process_one(
        eng,
        consumer="agent",
        stream="s",
        offset=1,
        body=body.encode(),
        handler=lambda conn, m: seen.append(m.raw_event_id),
        max_attempts=1,
        message_model=IngestedEvent,
    )
    assert ok and seen == [5]
