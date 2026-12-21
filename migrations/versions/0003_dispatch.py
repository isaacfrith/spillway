"""Persist the dispatch identity and absolute deadline before contacting Docker."""

from alembic import op

revision = "0003"
down_revision = "0002"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE runs
          ADD COLUMN driver_name text UNIQUE,
          ADD COLUMN dispatch_at timestamptz,
          ADD COLUMN deadline timestamptz,
          ADD COLUMN finished_at timestamptz,
          ADD COLUMN cancel_reason text,
          ADD COLUMN execution_note text
    """)
    op.execute("CREATE INDEX runs_schedule ON runs(execution, created_at)")


def downgrade() -> None:
    op.execute("DROP INDEX runs_schedule")
    op.execute("""
        ALTER TABLE runs DROP COLUMN driver_name, DROP COLUMN dispatch_at,
          DROP COLUMN deadline, DROP COLUMN finished_at, DROP COLUMN cancel_reason,
          DROP COLUMN execution_note
    """)
