"""Database schema (SQLAlchemy Core) and engines.

Two Postgres roles:
  * jarvis_owner - owns schema ``jarvis``; used only for migrations.
  * jarvis_app   - SELECT/INSERT/UPDATE/DELETE on tables; no DDL, no TRUNCATE.
"""

from __future__ import annotations

from datetime import UTC, datetime
from functools import lru_cache
from typing import Literal

from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Engine,
    Float,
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
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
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
    # cold path: set when memories were extracted (or the event was judged not worth it)
    Column("extracted_at", DateTime(timezone=True)),
    Column("extract_batch_id", BigInteger),  # in flight in this llm_batches row
    Column("extract_attempts", Integer, nullable=False, server_default="0"),
    UniqueConstraint("source", "external_id", name="uq_raw_events_source_external"),
    Index(
        "ix_raw_events_unpublished", "source", "id", postgresql_where=text("published_at IS NULL")
    ),
    Index("ix_raw_events_occurred", "occurred_at"),
    Index(
        "ix_raw_events_unextracted",
        "source",
        "id",
        postgresql_where=text("extracted_at IS NULL AND extract_batch_id IS NULL"),
    ),
)

EMBED_DIM = 384  # BAAI/bge-small-en-v1.5
MEMORY_TYPES = ("episodic", "semantic", "goal", "procedural")
MEMORY_STATUSES = ("active", "pending", "superseded")
CANDIDATE_STATES = ("new", "merged", "inserted", "review", "review_submitted", "discarded")
TS = DateTime(timezone=True)

# Memory text is user content (L4): it is never logged, only shown to the user via the CLI.
memories = Table(
    "memories",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("type", Text, nullable=False),
    Column("text", Text, nullable=False),
    Column("about", Text),
    Column("attrs", JSONB, nullable=False, server_default=text("'{}'::jsonb")),
    Column("embedding", Vector(EMBED_DIM), nullable=False),
    Column("confidence", Float, nullable=False),
    # procedural memories (standing rules) start 'pending' until the user confirms them
    Column("status", Text, nullable=False),
    Column("source_event_ids", ARRAY(BigInteger), nullable=False, server_default=text("'{}'")),
    Column("evidence_count", Integer, nullable=False, server_default="1"),
    Column("first_seen_at", TS),
    Column("last_confirmed_at", TS, nullable=False),  # drives decay
    Column("superseded_by", BigInteger),
    Column("user_edited", Boolean, nullable=False, server_default=text("false")),
    Column("created_at", TS, nullable=False, server_default=func.now()),
    Column("updated_at", TS, nullable=False, server_default=func.now()),
    CheckConstraint(f"type IN {MEMORY_TYPES}", name="ck_memories_type"),
    CheckConstraint(f"status IN {MEMORY_STATUSES}", name="ck_memories_status"),
    CheckConstraint("confidence >= 0 AND confidence <= 1", name="ck_memories_confidence"),
    Index("ix_memories_type_status", "type", "status"),
    Index(
        "ix_memories_embedding",
        "embedding",
        postgresql_using="hnsw",
        postgresql_with={"m": 16, "ef_construction": 64},
        postgresql_ops={"embedding": "vector_cosine_ops"},
    ),
)

llm_batches = Table(
    "llm_batches",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("provider_batch_id", Text, unique=True),
    Column("kind", Text, nullable=False),  # extract | adjudicate
    Column("status", Text, nullable=False),  # submitted | applied | canceled
    Column("request_count", Integer, nullable=False),
    Column("items", JSONB, nullable=False),  # custom_id -> [raw_event ids] / [candidate id]
    Column("usage", JSONB),  # token totals; no content
    Column("result_counts", JSONB),
    Column("created_at", TS, nullable=False, server_default=func.now()),
    Column("applied_at", TS),
    CheckConstraint("kind IN ('extract', 'adjudicate')", name="ck_llm_batches_kind"),
    CheckConstraint("status IN ('submitted', 'applied', 'canceled')", name="ck_llm_batches_status"),
)

# Staging area between extraction and merge. Purged after candidate_retention_days.
memory_candidates = Table(
    "memory_candidates",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("batch_id", BigInteger, nullable=False),
    Column("type", Text, nullable=False),
    Column("text", Text, nullable=False),
    Column("about", Text),
    Column("confidence", Float, nullable=False),
    Column("event_date", TS),
    Column("evidence_at", TS),  # latest occurred_at of the source events
    Column("source_event_ids", ARRAY(BigInteger), nullable=False),
    Column("from_user", Boolean, nullable=False, server_default=text("false")),
    Column("embedding", Vector(EMBED_DIM), nullable=False),
    Column("state", Text, nullable=False, server_default="new"),
    Column("memory_id", BigInteger),
    Column("review_batch_id", BigInteger),
    Column("created_at", TS, nullable=False, server_default=func.now()),
    Column("resolved_at", TS),
    CheckConstraint(f"type IN {MEMORY_TYPES}", name="ck_candidates_type"),
    CheckConstraint(f"state IN {CANDIDATE_STATES}", name="ck_candidates_state"),
    Index("ix_candidates_open", "state", "id", postgresql_where=text("resolved_at IS NULL")),
)

# Hot path (milestone 4). One run per raw event; an action is something Jarvis does or
# proposes. Action params and reasoning are user content (L4): stored, never logged.
AGENT_RUN_STATUSES = ("skipped", "gated_out", "decided", "error", "own_event")
ACTION_STATUSES = (
    "proposed",  # waiting for the user
    "approved",  # by a confirmed rule or the user; waiting to execute
    "executing",
    "done",
    "rejected",  # by the user
    "skipped",  # policy dropped it (duplicate, invalid, in the past)
    "expired",  # proposal outlived its event
    "failed",
    "removed",  # the user deleted the calendar event Jarvis created
)
ACTION_KINDS = ("calendar.add_event",)

agent_runs = Table(
    "agent_runs",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("raw_event_id", BigInteger, nullable=False, unique=True),
    Column("status", Text, nullable=False),
    Column("reason", Text),  # short code, e.g. too_old, not_relevant
    Column("gate_score", Float),
    Column("memory_ids", ARRAY(BigInteger), nullable=False, server_default=text("'{}'")),
    Column("summary", Text),  # Claude's short reasoning (L4)
    Column("usage", JSONB),
    Column("created_at", TS, nullable=False, server_default=func.now()),
    CheckConstraint(f"status IN {AGENT_RUN_STATUSES}", name="ck_agent_runs_status"),
)

agent_actions = Table(
    "agent_actions",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("run_id", BigInteger, nullable=False),
    Column("raw_event_id", BigInteger, nullable=False),
    Column("kind", Text, nullable=False),
    Column("params", JSONB, nullable=False),
    Column("status", Text, nullable=False),
    Column("policy_notes", ARRAY(Text), nullable=False, server_default=text("'{}'")),
    Column("rule_memory_id", BigInteger),
    Column("memory_ids", ARRAY(BigInteger), nullable=False, server_default=text("'{}'")),
    Column("confidence", Float, nullable=False),
    Column("reasoning", Text),
    Column("starts_at", TS),
    Column("external_id", Text),  # calendar event id once created
    Column("attempts", Integer, nullable=False, server_default="0"),
    Column("error_type", Text),
    Column("created_at", TS, nullable=False, server_default=func.now()),
    Column("updated_at", TS, nullable=False, server_default=func.now()),
    Column("decided_at", TS),
    Column("executed_at", TS),
    CheckConstraint(f"status IN {ACTION_STATUSES}", name="ck_agent_actions_status"),
    CheckConstraint(
        f"kind IN ({', '.join(repr(k) for k in ACTION_KINDS)})", name="ck_agent_actions_kind"
    ),
    Index("ix_agent_actions_status", "status", "id"),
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
