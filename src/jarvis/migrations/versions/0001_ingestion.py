"""ingestion tables (milestones 1-2)

Revision ID: 0001
Revises:
Create Date: 2026-12-05
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

S = "jarvis"
TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "raw_events",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("external_id", sa.Text, nullable=False),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("occurred_at", TS),
        sa.Column("payload", postgresql.JSONB, nullable=False),
        sa.Column("content_hash", sa.LargeBinary(32), nullable=False),
        sa.Column("ingested_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", TS),
        sa.UniqueConstraint("source", "external_id", name="uq_raw_events_source_external"),
        sa.CheckConstraint("source IN ('gmail','gcal')", name="ck_raw_events_source"),
        schema=S,
    )
    op.create_index(
        "ix_raw_events_unpublished",
        "raw_events",
        ["source", "id"],
        schema=S,
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.create_index("ix_raw_events_occurred", "raw_events", ["occurred_at"], schema=S)

    op.create_table(
        "sync_state",
        sa.Column("source", sa.Text, primary_key=True),
        sa.Column("cursor", sa.Text),
        sa.Column("last_success_at", TS),
        sa.Column("updated_at", TS, nullable=False, server_default=sa.func.now()),
        schema=S,
    )
    op.create_table(
        "watch_channels",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("channel_id", sa.Text, nullable=False, unique=True),
        sa.Column("resource_id", sa.Text),
        sa.Column("expires_at", TS, nullable=False),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("stopped_at", TS),
        schema=S,
    )
    op.create_table(
        "stream_offsets",
        sa.Column("consumer", sa.Text, primary_key=True),
        sa.Column("stream", sa.Text, primary_key=True),
        sa.Column("offset", sa.BigInteger, nullable=False),
        sa.Column("updated_at", TS, nullable=False, server_default=sa.func.now()),
        schema=S,
    )
    op.create_table(
        "failed_signals",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("consumer", sa.Text, nullable=False),
        sa.Column("stream", sa.Text, nullable=False),
        sa.Column("offset", sa.BigInteger, nullable=False),
        sa.Column("signal", postgresql.JSONB),
        sa.Column("error_type", sa.Text, nullable=False),
        sa.Column("attempts", sa.Integer, nullable=False),
        sa.Column("failed_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("replayed_at", TS),
        schema=S,
    )


def downgrade() -> None:
    for name in ("failed_signals", "stream_offsets", "watch_channels", "sync_state", "raw_events"):
        op.drop_table(name, schema=S)
