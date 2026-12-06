"""Alembic environment: always migrates as the schema owner role (jarvis_owner)."""

from alembic import context

from jarvis.db import SCHEMA, engine, metadata

with engine("owner").connect() as connection:
    context.configure(
        connection=connection,
        target_metadata=metadata,
        version_table_schema=SCHEMA,
        include_schemas=True,
    )
    with context.begin_transaction():
        context.run_migrations()
