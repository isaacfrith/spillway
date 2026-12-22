"""Bind an ordered set of proposals to a shared budget."""

from alembic import op

revision = "0005"
down_revision = "0004"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE plans (
            id uuid PRIMARY KEY REFERENCES experiments(id),
            slots integer NOT NULL CHECK (slots BETWEEN 1 AND 2),
            failure_limit integer NOT NULL CHECK (failure_limit BETWEEN 1 AND 6)
        )
    """)
    op.execute("""
        CREATE TABLE plan_members (
            plan_id uuid NOT NULL REFERENCES plans,
            ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 5),
            run_id uuid NOT NULL UNIQUE,
            PRIMARY KEY (plan_id, ordinal),
            FOREIGN KEY (plan_id,run_id) REFERENCES runs(experiment_id,id)
        )
    """)
    op.execute("""
        CREATE TABLE plan_approvals (
            plan_id uuid PRIMARY KEY REFERENCES plans,
            digest text NOT NULL,
            expires_at timestamptz NOT NULL,
            approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            CHECK (expires_at > approved_at)
        )
    """)
    for table in ("plans", "plan_members", "plan_approvals"):
        op.execute(f"""
            CREATE TRIGGER frozen BEFORE UPDATE OR DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION reject_spec_edit()
        """)


def downgrade() -> None:
    op.execute("DROP TABLE plan_approvals, plan_members, plans")
