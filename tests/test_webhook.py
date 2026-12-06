import base64
import json
import uuid

import pytest
from fastapi.testclient import TestClient

from jarvis.google.watch import gcal_channel_token
from jarvis.webhook.app import create_app
from jarvis.webhook.verify import AuthError, GcalChannelVerifier

KEY = "test-hmac-key"


class FakeSink:
    def __init__(self, fail: bool = False):
        self.published = []
        self.fail = fail

    async def start(self): ...
    async def close(self): ...

    async def publish(self, msg, *, message_id=None):
        if self.fail:
            raise ConnectionError("broker down")
        self.published.append(msg)


def fake_oidc(token: str):
    if token != "good-jwt":
        raise AuthError("invalid OIDC token (ValueError)")
    return {"email": "push@my-proj-1.iam.gserviceaccount.com"}


@pytest.fixture
def make_client(settings):
    def _make(sink=None):
        sink = sink or FakeSink()
        app = create_app(
            settings, sink, gmail_verifier=fake_oidc, gcal_verifier=GcalChannelVerifier(KEY)
        )
        return TestClient(app), sink

    return _make


def gmail_body(
    email="me@example.com",
    history_id=1234,
    sub="projects/my-proj-1/subscriptions/jarvis-gmail-push",
):
    data = base64.b64encode(json.dumps({"emailAddress": email, "historyId": history_id}).encode())
    return {"message": {"data": data.decode(), "messageId": "1"}, "subscription": sub}


def gcal_headers(state="exists", token=None, channel_id=None):
    channel_id = channel_id or f"jarvis-gcal-{uuid.uuid4()}"
    return {
        "X-Goog-Channel-ID": channel_id,
        "X-Goog-Channel-Token": token or gcal_channel_token(KEY, channel_id),
        "X-Goog-Resource-State": state,
        "X-Goog-Message-Number": "7",
        "X-Goog-Resource-ID": "abc",
    }


# ---------------------------------------------------------------- gmail
def test_gmail_valid_publishes_content_free_signal(make_client):
    client, sink = make_client()
    r = client.post("/hooks/gmail", json=gmail_body(), headers={"Authorization": "Bearer good-jwt"})
    assert r.status_code == 204
    (sig,) = sink.published
    assert sig.source == "gmail" and sig.history_id == 1234 and sig.reason == "push"
    assert "example.com" not in sig.model_dump_json()  # no mailbox address in the queue


@pytest.mark.parametrize("auth", [None, "Basic abc", "Bearer forged"])
def test_gmail_rejects_bad_auth(make_client, auth):
    client, sink = make_client()
    headers = {"Authorization": auth} if auth else {}
    assert client.post("/hooks/gmail", json=gmail_body(), headers=headers).status_code == 401
    assert sink.published == []


def test_gmail_rejects_other_mailbox(make_client):
    client, sink = make_client()
    r = client.post(
        "/hooks/gmail",
        json=gmail_body(email="attacker@evil.com"),
        headers={"Authorization": "Bearer good-jwt"},
    )
    assert r.status_code == 403 and sink.published == []


def test_gmail_rejects_other_subscription(make_client):
    client, _ = make_client()
    r = client.post(
        "/hooks/gmail",
        json=gmail_body(sub="projects/other-proj/subscriptions/x1x"),
        headers={"Authorization": "Bearer good-jwt"},
    )
    assert r.status_code == 403


def test_gmail_rejects_garbage_payload(make_client):
    client, _ = make_client()
    r = client.post(
        "/hooks/gmail",
        json={"message": {"data": "!!notb64"}, "subscription": "x"},
        headers={"Authorization": "Bearer good-jwt"},
    )
    assert r.status_code == 400


def test_gmail_oversized_body(make_client):
    client, _ = make_client()
    r = client.post(
        "/hooks/gmail",
        content=b"x" * 5000,
        headers={"Authorization": "Bearer good-jwt", "Content-Type": "application/json"},
    )
    assert r.status_code == 413


def test_gmail_broker_down_returns_503_for_retry(make_client):
    client, _ = make_client(FakeSink(fail=True))
    r = client.post("/hooks/gmail", json=gmail_body(), headers={"Authorization": "Bearer good-jwt"})
    assert r.status_code == 503


# ---------------------------------------------------------------- gcal
def test_gcal_valid(make_client):
    client, sink = make_client()
    r = client.post("/hooks/gcal", headers=gcal_headers())
    assert r.status_code == 204
    (sig,) = sink.published
    assert sig.source == "gcal" and sig.resource_state == "exists" and sig.message_number == 7


def test_gcal_sync_handshake_not_published(make_client):
    client, sink = make_client()
    assert client.post("/hooks/gcal", headers=gcal_headers(state="sync")).status_code == 204
    assert sink.published == []


def test_gcal_forged_token(make_client):
    client, sink = make_client()
    r = client.post("/hooks/gcal", headers=gcal_headers(token="0" * 64))
    assert r.status_code == 401 and sink.published == []


def test_gcal_token_bound_to_channel(make_client):
    client, _ = make_client()
    other = f"jarvis-gcal-{uuid.uuid4()}"
    h = gcal_headers(token=gcal_channel_token(KEY, other))  # valid token, wrong channel
    assert client.post("/hooks/gcal", headers=h).status_code == 401


def test_gcal_bad_channel_format(make_client):
    client, _ = make_client()
    h = gcal_headers(channel_id="evil-channel")
    assert client.post("/hooks/gcal", headers=h).status_code == 401


def test_gcal_bad_state(make_client):
    client, _ = make_client()
    assert client.post("/hooks/gcal", headers=gcal_headers(state="deleted")).status_code == 400


def test_no_docs_exposed(make_client):
    client, _ = make_client()
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404
