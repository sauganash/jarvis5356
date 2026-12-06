"""Non-secret runtime configuration, read from JARVIS_* environment variables (or .env).

Secrets never live here: they are read from files via ``jarvis.secretstore``.
"""

from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_EMAIL_RE = re.compile(r"^[^@\s]{1,64}@[A-Za-z0-9.-]{1,253}\.[A-Za-z]{2,63}$")
_TOPIC_RE = re.compile(r"^projects/[a-z][a-z0-9-]{4,28}[a-z0-9]/topics/[A-Za-z][\w.~+%-]{2,254}$")
_NAME_RE = re.compile(r"^[^\W\d_][\w .'-]{0,79}$")  # letters (any script), spaces, . ' -
_SUB_RE = re.compile(
    r"^projects/[a-z][a-z0-9-]{4,28}[a-z0-9]/subscriptions/[A-Za-z][\w.~+%-]{2,254}$"
)


class ConfigError(RuntimeError):
    """A required setting is missing or invalid."""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="JARVIS_", env_file=".env", extra="ignore")

    env: Literal["local", "aws"] = "local"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    secrets_dir: Path = Path("./secrets")

    # --- Postgres ---------------------------------------------------------
    pg_host: str = "127.0.0.1"
    pg_port: int = Field(5432, ge=1, le=65535)
    pg_db: str = Field("jarvis", pattern=r"^[a-z_][a-z0-9_]{0,62}$")

    # --- RabbitMQ ---------------------------------------------------------
    rabbit_host: str = "127.0.0.1"
    rabbit_port: int = Field(5672, ge=1, le=65535)
    rabbit_mgmt_port: int = Field(15672, ge=1, le=65535)
    rabbit_vhost: str = Field("jarvis", pattern=r"^[A-Za-z0-9_.-]{1,64}$")
    stream_max_age: str = Field("7D", pattern=r"^\d{1,4}[smhDMY]$")
    stream_max_bytes: int = Field(1_000_000_000, ge=10_000_000)

    # --- Google -----------------------------------------------------------
    google_account: str | None = None  # the mailbox this agent serves (L3 data)
    gcal_calendar_id: str = Field("primary", max_length=256)
    gmail_pubsub_topic: str | None = None  # projects/<p>/topics/<t>
    pubsub_subscription: str | None = None  # projects/<p>/subscriptions/<s>
    pubsub_push_audience: str | None = None
    pubsub_push_sa_email: str | None = None
    gmail_max_body_chars: int = Field(32_768, ge=1_024, le=1_000_000)

    # --- Webhook ----------------------------------------------------------
    public_base_url: str | None = None  # e.g. https://hooks.example.com
    webhook_host: str = "127.0.0.1"
    webhook_port: int = Field(8080, ge=1, le=65535)
    webhook_max_body: int = Field(65_536, ge=1_024, le=1_048_576)
    webhook_rate_per_sec: float = Field(20.0, gt=0, le=1_000)
    webhook_rate_burst: int = Field(50, ge=1, le=10_000)

    # --- Workers ----------------------------------------------------------
    consumer_max_attempts: int = Field(5, ge=1, le=20)
    reconcile_minutes: int = Field(60, ge=5, le=1_440)

    # --- Memory / cold path (milestone 3) -----------------------------------
    llm_model: str = Field("claude-sonnet-5-5", pattern=r"^claude-[a-z0-9-]{3,60}$")
    memory_lookback_days: int = Field(180, ge=1, le=3_650)
    memory_half_life_days: float = Field(180.0, gt=0, le=3_650)
    embed_model: str = Field("BAAI/bge-small-en-v1.5", max_length=200)
    embed_cache_dir: Path = Path("./models")
    extract_body_chars: int = Field(4_000, ge=200, le=50_000)
    extract_light_body_chars: int = Field(600, ge=0, le=10_000)  # promotions/social/forums
    extract_request_chars: int = Field(40_000, ge=2_000, le=400_000)
    extract_request_events: int = Field(40, ge=1, le=500)
    extract_max_requests_per_run: int = Field(200, ge=1, le=10_000)
    merge_duplicate_similarity: float = Field(0.92, gt=0, lt=1)
    merge_review_similarity: float = Field(0.72, gt=0, lt=1)
    memory_min_confidence: float = Field(0.5, ge=0, le=1)  # weaker extractions are dropped
    # Names the user goes by (comma separated), so Claude recognises the user in records.
    # Sent to Claude with each extraction request; names only, never email addresses.
    user_names: str = Field("", max_length=500)
    cold_path_auto: bool = False  # nightly extraction spends money: opt in explicitly
    cold_path_hour_utc: int = Field(10, ge=0, le=23)  # 10:00 UTC = 02:00/03:00 Pacific
    candidate_retention_days: int = Field(30, ge=1, le=365)

    # --- Agent / hot path (milestone 4) -------------------------------------
    user_timezone: str = Field("America/Los_Angeles", max_length=64)
    agent_gate_similarity: float = Field(0.60, ge=0, le=1)  # free local pre-filter
    agent_max_age_hours: int = Field(72, ge=1, le=24 * 30)  # older events never trigger actions
    agent_auto_min_confidence: float = Field(0.8, ge=0, le=1)
    agent_max_auto_per_day: int = Field(5, ge=0, le=100)
    agent_reminder_minutes: str = Field("1440,60", max_length=100)  # default reminders

    @field_validator("user_timezone")
    @classmethod
    def _tz(cls, v: str) -> str:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        try:
            ZoneInfo(v)
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError("unknown IANA time zone, e.g. America/Los_Angeles") from None
        return v

    @field_validator("agent_reminder_minutes")
    @classmethod
    def _reminders(cls, v: str) -> str:
        try:
            mins = [int(x) for x in v.split(",") if x.strip()]
        except ValueError:
            raise ValueError("comma-separated minutes, e.g. 1440,60") from None
        if len(mins) > 5 or any(m < 0 or m > 40_320 for m in mins):
            raise ValueError("at most 5 reminders, each 0-40320 minutes")
        return ",".join(str(m) for m in mins)

    @property
    def reminder_minutes(self) -> list[int]:
        return [int(x) for x in self.agent_reminder_minutes.split(",") if x]

    @field_validator("google_account", "pubsub_push_sa_email")
    @classmethod
    def _email(cls, v: str | None) -> str | None:
        if v is not None and not _EMAIL_RE.fullmatch(v):
            raise ValueError("not a valid email address")
        return v.lower() if v else v

    @field_validator("gmail_pubsub_topic")
    @classmethod
    def _topic(cls, v: str | None) -> str | None:
        if v is not None and not _TOPIC_RE.fullmatch(v):
            raise ValueError("expected projects/<project>/topics/<topic>")
        return v

    @field_validator("pubsub_subscription")
    @classmethod
    def _sub(cls, v: str | None) -> str | None:
        if v is not None and not _SUB_RE.fullmatch(v):
            raise ValueError("expected projects/<project>/subscriptions/<name>")
        return v

    @field_validator("public_base_url")
    @classmethod
    def _https(cls, v: str | None) -> str | None:
        if v is None:
            return v
        if not re.fullmatch(r"https://[A-Za-z0-9.-]{1,253}(:\d{1,5})?", v.rstrip("/")):
            raise ValueError("public_base_url must be https://<host> with no path")
        return v.rstrip("/")

    @field_validator("user_names")
    @classmethod
    def _names(cls, v: str) -> str:
        names = [" ".join(n.split()) for n in v.split(",") if n.strip()]
        if len(names) > 8:
            raise ValueError("at most 8 names")
        for n in names:
            if not _NAME_RE.fullmatch(n):
                raise ValueError("names may contain only letters, spaces, . ' and -")
        return ", ".join(names)

    @property
    def user_name_list(self) -> list[str]:
        return [n for n in self.user_names.split(", ") if n]

    @field_validator("merge_review_similarity")
    @classmethod
    def _review_below_dup(cls, v: float, info) -> float:  # type: ignore[no-untyped-def]
        dup = info.data.get("merge_duplicate_similarity")
        if dup is not None and v >= dup:
            raise ValueError("merge_review_similarity must be below merge_duplicate_similarity")
        return v

    def need(self, name: str) -> str:
        """Return a required optional setting or fail with a clear message."""
        value = getattr(self, name)
        if value in (None, ""):
            raise ConfigError(f"JARVIS_{name.upper()} is not set")
        return str(value)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
