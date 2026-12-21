"""Store experiment inputs, proposals and execution state independently."""

from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE experiments (
            id uuid PRIMARY KEY,
            name text NOT NULL,
            snapshot jsonb NOT NULL,
            source_revision text NOT NULL,
            catalogue_digest text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE TABLE specifications (
            id uuid PRIMARY KEY,
            experiment_id uuid NOT NULL REFERENCES experiments,
            parent_id uuid,
            settings jsonb NOT NULL,
            changed_key text,
            hypothesis text,
            prediction jsonb,
            UNIQUE (experiment_id, id),
            CHECK ((parent_id IS NULL) = (changed_key IS NULL))
        )
    """)
    op.execute("""
        CREATE UNIQUE INDEX one_baseline ON specifications(experiment_id)
        WHERE parent_id IS NULL
    """)
    op.execute("""
        CREATE TABLE runs (
            id uuid PRIMARY KEY,
            experiment_id uuid NOT NULL,
            specification_id uuid NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            execution text NOT NULL DEFAULT 'proposed' CHECK (execution IN
              ('proposed','approved','queued','submitting','running','reconciliation_required',
               'succeeded','failed','cancelled','cancellation_requested','rejected')),
            correctness text NOT NULL DEFAULT 'pending'
              CHECK (correctness IN ('pending','passed','failed','unavailable')),
            metrics text NOT NULL DEFAULT 'pending'
              CHECK (metrics IN ('pending','partial','complete','unavailable')),
            application_id text UNIQUE,
            lease_until timestamptz,
            UNIQUE (experiment_id, id),
            FOREIGN KEY (experiment_id, specification_id) REFERENCES specifications(experiment_id,id)
        )
    """)
    op.execute("""
        ALTER TABLE specifications ADD CONSTRAINT same_experiment_parent
        FOREIGN KEY (experiment_id, parent_id) REFERENCES runs(experiment_id,id)
    """)
    op.execute("""
        CREATE FUNCTION reject_spec_edit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'Experiment inputs and specifications are immutable'; END;
        $$
    """)
    for table in ("experiments", "specifications"):
        op.execute(f"""
            CREATE TRIGGER frozen BEFORE UPDATE OR DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION reject_spec_edit()
        """)
    op.execute("""
        CREATE TRIGGER frozen_identity BEFORE UPDATE OF id, experiment_id, specification_id ON runs
        FOR EACH ROW EXECUTE FUNCTION reject_spec_edit()
    """)


def downgrade() -> None:
    op.execute("ALTER TABLE specifications DROP CONSTRAINT same_experiment_parent")
    op.execute("DROP TABLE runs, specifications, experiments")
    op.execute("DROP FUNCTION reject_spec_edit()")
