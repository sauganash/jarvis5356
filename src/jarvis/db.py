"""Database schema (SQLAlchemy Core) and engines.

Two Postgres roles:
  * jarvis_owner - owns schema ``jarvis``; used only for migrations.
  * jarvis_app   - SELECT/INSERT/UPDATE/DELETE on tables; no DDL, no TRUNCATE.
"""

from __future__ import annotations

from datetime import UTC, datetime
from functools import lru_cache
from typing import Literal

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Engine,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
    create_engine,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import URL, Connection

from jarvis.config import get_settings
from jarvis.secretstore import read_secret

SCHEMA = "jarvis"
metadata = MetaData(schema=SCHEMA)

raw_events = Table(
    "raw_events",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("source", Text, nullable=False),
    Column("external_id", Text, nullable=False),
    Column("kind", Text, nullable=False),
    Column("occurred_at", DateTime(timezone=True)),
    Column("payload", JSONB, nullable=False),
    Column("content_hash", LargeBinary(32), nullable=False),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("published_at", DateTime(timezone=True)),
    UniqueConstraint("source", "external_id", name="uq_raw_events_source_external"),
    Index(
        "ix_raw_events_unpublished", "source", "id", postgresql_where=text("published_at IS NULL")
    ),
    Index("ix_raw_events_occurred", "occurred_at"),
)

sync_state = Table(
    "sync_state",
    metadata,
    Column("source", Text, primary_key=True),
    Column("cursor", Text),  # gmail historyId / gcal nextSyncToken
    Column("last_success_at", DateTime(timezone=True)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

watch_channels = Table(
    "watch_channels",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("source", Text, nullable=False),
    Column("channel_id", Text, nullable=False, unique=True),
    Column("resource_id", Text),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("stopped_at", DateTime(timezone=True)),
)

stream_offsets = Table(
    "stream_offsets",
    metadata,
    Column("consumer", Text, primary_key=True),
    Column("stream", Text, primary_key=True),
    Column("offset", BigInteger, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

failed_signals = Table(
    "failed_signals",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("consumer", Text, nullable=False),
    Column("stream", Text, nullable=False),
    Column("offset", BigInteger, nullable=False),
    Column("signal", JSONB),  # ids/cursors only (see signals.py); null if unparseable
    Column("error_type", Text, nullable=False),
    Column("attempts", Integer, nullable=False),
    Column("failed_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("replayed_at", DateTime(timezone=True)),
)

Role = Literal["app", "owner"]


def make_url(role: Role) -> URL:
    s = get_settings()
    return URL.create(
        "postgresql+psycopg",
        username=f"jarvis_{role}",
        password=read_secret(f"pg_{role}_password"),
        host=s.pg_host,
        port=s.pg_port,
        database=s.pg_db,
    )


@lru_cache(maxsize=2)
def engine(role: Role = "app") -> Engine:
    return create_engine(
        make_url(role),
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=2,
        connect_args={"connect_timeout": 10, "application_name": f"jarvis-{role}"},
    )


def advisory_xact_lock(conn: Connection, key: str) -> None:
    """Serialise work on one resource (e.g. one mailbox cursor) across processes."""
    conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": key})


def utcnow() -> datetime:
    return datetime.now(UTC)
