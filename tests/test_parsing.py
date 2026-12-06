import base64

import pytest
from pydantic import ValidationError

from jarvis.google.gcal import event_payload
from jarvis.google.gmail import html_to_text, message_payload
from jarvis.signals import Signal


def b64(s: str) -> str:
    return base64.urlsafe_b64encode(s.encode()).decode().rstrip("=")


def test_gmail_prefers_plain_text_and_truncates():
    msg = {
        "id": "m1",
        "threadId": "t1",
        "labelIds": ["INBOX"],
        "snippet": "Open house",
        "payload": {
            "mimeType": "multipart/alternative",
            "headers": [
                {"name": "Subject", "value": "Open House Sun"},
                {"name": "From", "value": "agent@realty.com"},
                {"name": "X-Secret-Header", "value": "dropped"},
            ],
            "parts": [
                {"mimeType": "text/plain", "body": {"data": b64("Saratoga 4BR $2.3M " * 100)}},
                {"mimeType": "text/html", "body": {"data": b64("<p>ignored</p>")}},
            ],
        },
    }
    p = message_payload(msg, max_chars=1024)
    assert p["headers"]["subject"] == "Open House Sun"
    assert "x-secret-header" not in p["headers"]
    assert p["body_text"].startswith("Saratoga 4BR")
    assert len(p["body_text"]) == 1024 and p["body_truncated"] is True


def test_gmail_html_fallback_strips_scripts():
    msg = {
        "id": "m2",
        "payload": {
            "mimeType": "text/html",
            "body": {
                "data": b64(
                    "<html><script>alert(1)</script><style>x{}</style><b>Sun 2-4PM</b></html>"
                )
            },
        },
    }
    assert message_payload(msg, 1024)["body_text"] == "Sun 2-4PM"


def test_gmail_deep_mime_is_bounded():
    part = {"mimeType": "text/plain", "body": {"data": b64("deep")}}
    for _ in range(50):
        part = {"mimeType": "multipart/mixed", "parts": [part]}
    assert message_payload({"id": "m3", "payload": part}, 1024)["body_text"] == ""


def test_html_to_text():
    assert html_to_text("<div>a</div><div>b</div>") == "a\nb"


def test_gcal_payload_drops_attendee_emails():
    ev = {
        "id": "e1",
        "summary": "Open House",
        "attendees": [{"email": "x@y.com"}],
        "start": {"dateTime": "2026-12-06T14:00:00-08:00"},
        "organizer": {"self": True},
    }
    p = event_payload(ev)
    assert p["attendee_count"] == 1 and "x@y.com" not in str(p) and p["organizer_self"]


def test_signal_rejects_unknown_fields_and_mixed_sources():
    with pytest.raises(ValidationError):
        Signal(source="gmail", reason="push", body="hello")  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Signal(source="gmail", reason="push", resource_state="exists")
    with pytest.raises(ValidationError):
        Signal(source="gcal", reason="push", channel_id="not-ours")
    s = Signal(source="gcal", reason="reconcile")
    assert Signal.model_validate_json(s.model_dump_json()) == s


def test_watch_failure_log_masks_email(caplog):
    from types import SimpleNamespace

    from googleapiclient.errors import HttpError

    from jarvis.scheduler import _log_renew_failure

    err = HttpError(SimpleNamespace(status=400, reason="Bad Request"), b"{}")
    err.reason = "Invalid topicName for someone@example.com"
    with caplog.at_level("ERROR"):
        _log_renew_failure("gmail watch renewal failed", err)
    rec = caplog.records[-1]
    assert rec.http_status == 400
    assert "someone@example.com" not in rec.google_reason
    assert "<email>" in rec.google_reason
