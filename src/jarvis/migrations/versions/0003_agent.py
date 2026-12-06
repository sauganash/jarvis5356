"""agent tables (milestone 4: hot path)

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-06
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

S = "jarvis"
TS = sa.DateTime(timezone=True)
RUN_STATUSES = "('skipped', 'gated_out', 'decided', 'error', 'own_event')"
ACTION_STATUSES = (
    "('proposed', 'approved', 'executing', 'done', 'rejected', 'skipped', 'expired', "
    "'failed', 'removed')"
)
ACTION_KINDS = "('calendar.add_event')"
EMPTY = sa.text("'{}'")


def upgrade() -> None:
    op.create_table(
        "agent_runs",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("raw_event_id", sa.BigInteger, nullable=False, unique=True),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("reason", sa.Text),
        sa.Column("gate_score", sa.Float),
        sa.Column(
            "memory_ids", postgresql.ARRAY(sa.BigInteger), nullable=False, server_default=EMPTY
        ),
        sa.Column("summary", sa.Text),
        sa.Column("usage", postgresql.JSONB),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint(f"status IN {RUN_STATUSES}", name="ck_agent_runs_status"),
        schema=S,
    )
    op.create_table(
        "agent_actions",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("run_id", sa.BigInteger, nullable=False),
        sa.Column("raw_event_id", sa.BigInteger, nullable=False),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("params", postgresql.JSONB, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("policy_notes", postgresql.ARRAY(sa.Text), nullable=False, server_default=EMPTY),
        sa.Column("rule_memory_id", sa.BigInteger),
        sa.Column(
            "memory_ids", postgresql.ARRAY(sa.BigInteger), nullable=False, server_default=EMPTY
        ),
        sa.Column("confidence", sa.Float, nullable=False),
        sa.Column("reasoning", sa.Text),
        sa.Column("starts_at", TS),
        sa.Column("external_id", sa.Text),
        sa.Column("attempts", sa.Integer, nullable=False, server_default="0"),
        sa.Column("error_type", sa.Text),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", TS, nullable=False, server_default=sa.func.now()),
        sa.Column("decided_at", TS),
        sa.Column("executed_at", TS),
        sa.CheckConstraint(f"status IN {ACTION_STATUSES}", name="ck_agent_actions_status"),
        sa.CheckConstraint(f"kind IN {ACTION_KINDS}", name="ck_agent_actions_kind"),
        schema=S,
    )
    op.create_index("ix_agent_actions_status", "agent_actions", ["status", "id"], schema=S)


def downgrade() -> None:
    op.drop_table("agent_actions", schema=S)
    op.drop_table("agent_runs", schema=S)
