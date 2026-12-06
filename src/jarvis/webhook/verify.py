"""Authenticity checks for incoming Google notifications."""

from __future__ import annotations

import hmac
import re
from typing import Any

import cachecontrol
import google.auth.transport.requests
import requests
from google.oauth2 import id_token

from jarvis.google.watch import gcal_channel_token

GCAL_CHANNEL_RE = re.compile(r"^jarvis-gcal-[0-9a-f-]{36}$")
_ISSUERS = frozenset({"accounts.google.com", "https://accounts.google.com"})


class AuthError(Exception):
    """Notification failed authentication. Message is safe to log (no token contents)."""


class PubSubOidcVerifier:
    """Verifies the OIDC JWT that a Pub/Sub push subscription attaches.

    Checks signature (Google certs, cached per HTTP cache headers), expiry, audience,
    issuer, and that the token was minted for our push service account.
    """

    def __init__(self, audience: str, service_account_email: str) -> None:
        self._audience = audience
        self._email = service_account_email.lower()
        session = cachecontrol.CacheControl(requests.Session())
        self._request = google.auth.transport.requests.Request(session=session)

    def __call__(self, token: str) -> dict[str, Any]:
        try:
            claims = id_token.verify_oauth2_token(
                token, self._request, audience=self._audience, clock_skew_in_seconds=10
            )
        except Exception as exc:  # noqa: BLE001 - google-auth raises several types
            raise AuthError(f"invalid OIDC token ({type(exc).__name__})") from None
        if claims.get("iss") not in _ISSUERS:
            raise AuthError("unexpected issuer")
        if (
            str(claims.get("email", "")).lower() != self._email
            or claims.get("email_verified") is not True
        ):
            raise AuthError("token not issued for the configured push service account")
        return claims


class GcalChannelVerifier:
    def __init__(self, hmac_key: str) -> None:
        self._key = hmac_key

    def __call__(self, channel_id: str | None, token: str | None) -> str:
        if not channel_id or not GCAL_CHANNEL_RE.fullmatch(channel_id):
            raise AuthError("unknown channel id format")
        if not token or len(token) > 256:
            raise AuthError("missing channel token")
        expected = gcal_channel_token(self._key, channel_id)
        if not hmac.compare_digest(token.encode(), expected.encode()):
            raise AuthError("channel token mismatch")
        return channel_id
