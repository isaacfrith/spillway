"""Transactional proposal storage. No submission privileges are exposed here."""

import json
import os
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Connection, create_engine, text

from spillway.domain import WORKLOADS, Benchmark, Catalogue, Settings, Variant

engine = create_engine(
    os.environ.get(
        "SPILLWAY_DATABASE_URL",
        "postgresql+psycopg://spillway:local-development-only@127.0.0.1:55432/spillway",
    ),
    pool_pre_ping=True,
)


def list_runs(db: Connection, limit: int | None) -> list[dict[str, Any]]:
    rows = db.execute(
        text("""
            SELECT r.id, r.experiment_id, e.name, e.benchmark, s.parent_id, s.changed_key,
                   r.execution, r.correctness, r.metrics, r.created_at, r.application_id,
                   r.collection_attempts, s.settings, r.execution_note,
                   e.snapshot->>'name' AS snapshot_name, j.name AS job_name,
                   j.version AS job_version, r.output_files,
                   m.summary->'metrics'->'duration_ms' AS duration_ms,
                   m.summary->'metrics'->'disk_spill_bytes' AS disk_spill_bytes
            FROM runs r JOIN experiments e ON e.id=r.experiment_id
            JOIN specifications s ON s.id=r.specification_id
            LEFT JOIN job_versions j ON j.id=e.job_id
            LEFT JOIN metric_snapshots m ON m.run_id=r.id
            ORDER BY r.created_at DESC, r.id DESC LIMIT :limit
        """),
        {"limit": limit},
    ).mappings()
    return [dict(row) for row in rows]


def read_run(db: Connection, run_id: UUID) -> dict[str, Any]:
    row = (
        db.execute(
            text("""
            SELECT r.*, s.parent_id, s.settings, s.hypothesis, s.prediction, s.changed_key,
                   e.name, e.benchmark, e.snapshot, e.source_revision, e.catalogue_digest,
                   e.job_id, j.name AS job_name, j.version AS job_version, j.sha256 AS job_sha256,
                   a.approved_at, a.expires_at, a.approved_by, a.digest AS approval_digest,
                   a.envelope AS approved_specification
            FROM runs r JOIN specifications s ON s.id=r.specification_id
            JOIN experiments e ON e.id=r.experiment_id
            LEFT JOIN job_versions j ON j.id=e.job_id
            LEFT JOIN approvals a ON a.run_id=r.id WHERE r.id=:id
        """),
            {"id": run_id},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        raise LookupError(f"Unknown run {run_id}")
    return dict(row)


def _run(db: Connection, experiment: UUID, spec: UUID) -> dict[str, Any]:
    run_id = uuid4()
    db.execute(
        text("INSERT INTO runs(id, experiment_id, specification_id) VALUES (:id,:exp,:spec)"),
        {"id": run_id, "exp": experiment, "spec": spec},
    )
    return read_run(db, run_id)


def _specification(
    db: Connection,
    experiment: UUID,
    settings: Settings,
    parent: UUID | None = None,
    key: str | None = None,
    variant: Variant | None = None,
) -> dict[str, Any]:
    spec = uuid4()
    db.execute(
        text("""
            INSERT INTO specifications
              (id, experiment_id, settings, parent_id, changed_key, hypothesis, prediction)
            VALUES (:id,:exp,:settings,:parent,:key,:hypothesis,:prediction)
        """),
        {
            "id": spec,
            "exp": experiment,
            "settings": json.dumps(settings),
            "parent": parent,
            "key": key,
            "hypothesis": variant.hypothesis if variant else None,
            "prediction": variant.prediction.model_dump_json() if variant else None,
        },
    )
    return _run(db, experiment, spec)


def baseline(
    db: Connection,
    name: str,
    snapshot: dict,
    revision: str,
    catalogue: Catalogue,
    benchmark: Benchmark = "sessionize",
    job_id: UUID | None = None,
) -> dict[str, Any]:
    experiment = uuid4()
    db.execute(
        text("""
            INSERT INTO experiments (id,name,snapshot,source_revision,catalogue_digest,benchmark,job_id)
            VALUES (:id,:name,:snapshot,:revision,:digest,:benchmark,:job_id)
        """),
        {
            "id": experiment,
            "name": name,
            "snapshot": json.dumps(snapshot),
            "revision": revision,
            "benchmark": benchmark,
            "job_id": job_id,
            "digest": catalogue.digest,
        },
    )
    return _specification(db, experiment, catalogue.defaults())


def propose(db: Connection, run_id: UUID, variant: Variant) -> dict[str, Any]:
    parent = read_run(db, run_id)
    workload = WORKLOADS[parent["benchmark"]]
    if variant.prediction.metric != workload.metric:
        raise ValueError(f"Predict a reduction in {workload.metric} for this benchmark")
    catalogue = workload.catalogue()
    if parent["catalogue_digest"] != catalogue.digest:
        raise ValueError("Catalogue changed since this experiment was created")
    key, settings = catalogue.derive(parent["settings"], variant.changes)
    return _specification(db, parent["experiment_id"], settings, run_id, key, variant)


def repeat(db: Connection, run_id: UUID) -> dict[str, Any]:
    original = read_run(db, run_id)
    return _run(db, original["experiment_id"], original["specification_id"])


def recover_expired(db: Connection) -> list[UUID]:
    """Quarantine lost leases while retaining application identities and capacity."""
    return list(
        db.scalars(
            text("""
        UPDATE runs SET execution='reconciliation_required'
        WHERE execution IN ('submitting','running','cancellation_requested')
          AND (lease_until IS NULL OR lease_until <= clock_timestamp())
        RETURNING id
    """)
        )
    )
