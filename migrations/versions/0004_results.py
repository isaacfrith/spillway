"""Keep raw observations and normalised measurements for offline comparisons."""

from alembic import op

revision = "0004"
down_revision = "0003"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE metric_snapshots (
            run_id uuid PRIMARY KEY REFERENCES runs,
            collected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            summary jsonb NOT NULL,
            raw jsonb NOT NULL
        )
    """)
    op.execute("""
        CREATE TRIGGER frozen BEFORE UPDATE OR DELETE ON metric_snapshots
        FOR EACH ROW EXECUTE FUNCTION reject_spec_edit()
    """)
    op.execute("""
        ALTER TABLE runs ADD COLUMN collection_attempts integer NOT NULL DEFAULT 0,
            ADD COLUMN retry_after timestamptz,
            ADD COLUMN collection_note text
    """)


def downgrade() -> None:
    op.execute("DROP TABLE metric_snapshots")
    op.execute(
        "ALTER TABLE runs DROP COLUMN collection_attempts, DROP COLUMN retry_after, DROP COLUMN collection_note"
    )
