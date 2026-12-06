"""Structured JSON logging.

Rules (see security baseline):
  * L5 (tokens, passwords) and L4 (email bodies/subjects, event titles) are NEVER logged.
  * L3 (email addresses, names, account ids) must be wrapped with ``e_tag``.
  * Log ids, counts, states and error types instead of content.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

# Keys that must never appear in log records, whatever the caller passes in ``extra``.
_FORBIDDEN_KEYS = frozenset(
    {
        "password",
        "token",
        "refresh_token",
        "access_token",
        "authorization",
        "secret",
        "body",
        "body_text",
        "subject",
        "snippet",
        "description",
        "summary",
        "payload",
    }
)
_STD_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message"}


def e_tag(value: object) -> str:
    """Wrap L3 personal data so log pipelines can find and mask it."""
    return "{E}" + str(value) + "{E}"


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key in _STD_ATTRS or key.startswith("_"):
                continue
            doc[key] = "[REDACTED]" if key.lower() in _FORBIDDEN_KEYS else value
        if record.exc_info and record.exc_info[0] is not None:
            # Type only: exception messages from HTTP clients can embed URLs/content.
            doc["exc_type"] = record.exc_info[0].__name__
        return json.dumps(doc, default=str)


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    # Third-party libraries log request URLs/bodies at DEBUG; keep them quiet.
    for noisy in ("googleapiclient", "google", "urllib3", "aio_pika", "aiormq", "httpx"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
