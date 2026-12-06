"""Google OAuth credentials and API clients."""

from __future__ import annotations

import json
from typing import Any

from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

from jarvis.secretstore import read_secret

# Least privilege: read mail; read+write calendar events (writes arrive in milestone 4).
SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/calendar.events",
]
TOKEN_URI = "https://oauth2.googleapis.com/token"  # noqa: S105 - pinned endpoint, not a secret

CLIENT_SECRET_NAME = "google_oauth_client.json"  # noqa: S105 - file name
REFRESH_TOKEN_NAME = "google_refresh_token"  # noqa: S105 - file name


def load_client_config() -> dict[str, Any]:
    cfg = json.loads(read_secret(CLIENT_SECRET_NAME))
    if "installed" not in cfg:
        raise ValueError("OAuth client must be of type 'Desktop app' (key 'installed')")
    installed = cfg["installed"]
    for key in ("client_id", "client_secret"):
        if not isinstance(installed.get(key), str) or not installed[key]:
            raise ValueError(f"OAuth client file missing {key}")
    return cfg


def load_credentials() -> Credentials:
    installed = load_client_config()["installed"]
    return Credentials(
        token=None,
        refresh_token=read_secret(REFRESH_TOKEN_NAME),
        token_uri=TOKEN_URI,
        client_id=installed["client_id"],
        client_secret=installed["client_secret"],
        scopes=SCOPES,
    )


def gmail_service(creds: Credentials | None = None) -> Any:
    return build("gmail", "v1", credentials=creds or load_credentials(), cache_discovery=False)


def calendar_service(creds: Credentials | None = None) -> Any:
    return build("calendar", "v3", credentials=creds or load_credentials(), cache_discovery=False)
