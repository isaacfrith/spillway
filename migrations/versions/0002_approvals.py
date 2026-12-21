"""Retain the precise envelope authorised by the local operator."""

from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE approvals (
            run_id uuid PRIMARY KEY REFERENCES runs,
            digest text NOT NULL UNIQUE,
            envelope jsonb NOT NULL,
            approved_by text NOT NULL,
            approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            expires_at timestamptz NOT NULL,
            CHECK (expires_at > approved_at)
        )
    """)
    op.execute("""
        CREATE TRIGGER frozen BEFORE UPDATE OR DELETE ON approvals
        FOR EACH ROW EXECUTE FUNCTION reject_spec_edit()
    """)


def downgrade() -> None:
    op.execute("DROP TABLE approvals")
