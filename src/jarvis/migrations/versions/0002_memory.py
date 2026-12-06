"""memory tables (milestone 3: cold path)

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-05
"""

import sqlalchemy as sa
from alembic import op
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

S = "jarvis"
TS = sa.DateTime(timezone=True)
DIM = 384
TYPES = "('episodic', 'semantic', 'goal', 'procedural')"


def upgrade() -> None:
    op.add_column("raw_events", sa.Column("extracted_at", TS), schema=S)
    op.add_column("raw_events", sa.Column("extract_batch_id", sa.BigInteger), schema=S)
    op.add_column(
        "raw_events",
        sa.Column("extract_attempts", sa.Integer, nullable=False, server_default="0"),
        schema=S,
    )
    op.create_index(
        "ix_raw_events_unextracted",
        "raw_events",
        ["source", "id"],
        schema=S,
        postgresql_where=sa.text("extracted_at IS NULL AND extract_batch_id IS NULL"),
    )

    op.create_table(
        "memories",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("type", sa.Text, nullable=False),
        sa.Column("text", sa.Text, nullable=False),
        sa.Column("about", sa.Text),
        sa.Column("attrs", postgresql.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("embedding", Vector(DIM), nullable=False),
        sa.Column("confidence", sa.Float, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column(
            "source_event_ids",
            postgresql.ARRAY(sa.BigInteger),
            nullable=False,
            server_default=sa.text("'{}'"),
        ),
        sa.Column("evidence_count", sa.Integer, nullable=False, server_default="1"),
        sa.Column("first_seen_at", TS),
        sa.Column("last_confirmed_at", TS, nullable=False),
        sa.Column("superseded_by", sa.BigInteger),
        sa.Column("user_edited", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", TS, nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint(f"type IN {TYPES}", name="ck_memories_type"),
        sa.CheckConstraint(
            "status IN ('active', 'pending', 'superseded')", name="ck_memories_status"
        ),
        sa.CheckConstraint("confidence >= 0 AND confidence <= 1", name="ck_memories_confidence"),
        schema=S,
    )
    op.create_index("ix_memories_type_status", "memories", ["type", "status"], schema=S)
    op.create_index(
        "ix_memories_embedding",
        "memories",
        ["embedding"],
        schema=S,
        postgresql_using="hnsw",
        postgresql_with={"m": 16, "ef_construction": 64},
        postgresql_ops={"embedding": "vector_cosine_ops"},
    )

    op.create_table(
        "llm_batches",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("provider_batch_id", sa.Text, unique=True),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("request_count", sa.Integer, nullable=False),
        sa.Column("items", postgresql.JSONB, nullable=False),
        sa.Column("usage", postgresql.JSONB),
        sa.Column("result_counts", postgresql.JSONB),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("applied_at", TS),
        sa.CheckConstraint("kind IN ('extract', 'adjudicate')", name="ck_llm_batches_kind"),
        sa.CheckConstraint(
            "status IN ('submitted', 'applied', 'canceled')", name="ck_llm_batches_status"
        ),
        schema=S,
    )

    op.create_table(
        "memory_candidates",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("batch_id", sa.BigInteger, nullable=False),
        sa.Column("type", sa.Text, nullable=False),
        sa.Column("text", sa.Text, nullable=False),
        sa.Column("about", sa.Text),
        sa.Column("confidence", sa.Float, nullable=False),
        sa.Column("event_date", TS),
        sa.Column("evidence_at", TS),
        sa.Column("source_event_ids", postgresql.ARRAY(sa.BigInteger), nullable=False),
        sa.Column("from_user", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column("embedding", Vector(DIM), nullable=False),
        sa.Column("state", sa.Text, nullable=False, server_default="new"),
        sa.Column("memory_id", sa.BigInteger),
        sa.Column("review_batch_id", sa.BigInteger),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("resolved_at", TS),
        sa.CheckConstraint(f"type IN {TYPES}", name="ck_candidates_type"),
        sa.CheckConstraint(
            "state IN ('new', 'merged', 'inserted', 'review', 'review_submitted', 'discarded')",
            name="ck_candidates_state",
        ),
        schema=S,
    )
    op.create_index(
        "ix_candidates_open",
        "memory_candidates",
        ["state", "id"],
        schema=S,
        postgresql_where=sa.text("resolved_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_table("memory_candidates", schema=S)
    op.drop_table("llm_batches", schema=S)
    op.drop_table("memories", schema=S)
    op.drop_index("ix_raw_events_unextracted", table_name="raw_events", schema=S)
    for col in ("extract_attempts", "extract_batch_id", "extracted_at"):
        op.drop_column("raw_events", col, schema=S)
