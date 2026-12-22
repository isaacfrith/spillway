"""Identify the frozen workload and retain validated output file counts."""

from alembic import op

revision = "0006"
down_revision = "0005"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE experiments ADD COLUMN benchmark text NOT NULL DEFAULT 'sessionize'
        CHECK (benchmark IN ('sessionize','join','files'))
    """)
    op.execute("ALTER TABLE runs ADD COLUMN output_files integer CHECK (output_files > 0)")


def downgrade() -> None:
    op.execute("ALTER TABLE runs DROP COLUMN output_files")
    op.execute("ALTER TABLE experiments DROP COLUMN benchmark")
