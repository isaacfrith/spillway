"""Freeze imported source versions and bind them to experiments."""

from alembic import op

revision = "0007"
down_revision = "0006"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE job_versions (
            id uuid PRIMARY KEY,
            name text NOT NULL,
            version integer NOT NULL CHECK (version > 0),
            source text NOT NULL,
            sha256 text NOT NULL,
            transform jsonb,
            issue text,
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            UNIQUE(name, version), UNIQUE(name, sha256),
            CHECK ((transform IS NULL) <> (issue IS NULL))
        )
    """)
    op.execute("""
        CREATE TRIGGER frozen BEFORE UPDATE OR DELETE ON job_versions
        FOR EACH ROW EXECUTE FUNCTION reject_spec_edit()
    """)
    op.execute("""
        ALTER TABLE experiments DROP CONSTRAINT experiments_benchmark_check,
        ADD COLUMN job_id uuid REFERENCES job_versions,
        ADD CONSTRAINT experiments_benchmark_check CHECK (
            (benchmark IN ('sessionize','join','files') AND job_id IS NULL)
            OR (benchmark='transform' AND job_id IS NOT NULL)
        )
    """)


def downgrade() -> None:
    op.execute("""
        ALTER TABLE experiments DROP CONSTRAINT experiments_benchmark_check,
        DROP COLUMN job_id, ADD CONSTRAINT experiments_benchmark_check
        CHECK (benchmark IN ('sessionize','join','files'))
    """)
    op.execute("DROP TABLE job_versions")
