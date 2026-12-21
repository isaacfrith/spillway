"""PostgreSQL admission control and run lifecycle."""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import Connection, text

from spillway import approvals, storage

ACTIVE = ("submitting", "running", "reconciliation_required", "cancellation_requested")


@dataclass(frozen=True)
class Capacity:
    slots: int = 1
    cores: int = 2
    executor_mib: int = 2048
    driver_mib: int = 1024

    def fits(self, active: list[dict], candidate: dict) -> bool:
        if len(active) >= self.slots:
            return False
        environments = [
            row["approved_specification"]["environment"] for row in [*active, candidate]
        ]
        cores = sum(e["executor_count"] * e["executor_cores"] for e in environments)
        memory = sum(e["executor_count"] * e["executor_memory_mib"] for e in environments)
        return (
            cores <= self.cores
            and memory <= self.executor_mib
            and sum(e["driver_memory_mib"] for e in environments) <= self.driver_mib
        )


def active_ids(db: Connection) -> list[UUID]:
    return list(
        db.scalars(
            text("SELECT id FROM runs WHERE execution=ANY(:states)"), {"states": list(ACTIVE)}
        )
    )


def claim(db: Connection, capacity: Capacity) -> dict | None:
    """Reserve one slot globally. The transaction must commit before dispatch."""
    db.execute(text("SELECT pg_advisory_xact_lock(47712841)"))
    db.execute(
        text("""
        UPDATE runs SET execution='cancelled', finished_at=clock_timestamp(),
            cancel_reason='approval expired before dispatch',
            correctness='unavailable', metrics='unavailable'
        FROM approvals a WHERE a.run_id=runs.id AND runs.execution='queued'
          AND a.expires_at <= clock_timestamp()
    """)
    )
    active = [storage.read_run(db, key) for key in active_ids(db)]
    if any(not row["approved_specification"] for row in active):
        return None
    key = db.scalar(
        text("""
        SELECT id FROM runs WHERE execution='queued'
        ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
    """)
    )
    if key is None:
        return None
    run = storage.read_run(db, key)
    if not run["approved_specification"]:
        raise ValueError("Queued run lacks approval")
    if not capacity.fits(active, run):
        return None
    try:
        approvals.verify_approval(db, run)
    except (ValueError, OSError) as exc:
        db.execute(
            text("""
            UPDATE runs SET execution='rejected', execution_note=:note,
                finished_at=clock_timestamp(), correctness='unavailable', metrics='unavailable'
            WHERE id=:id
        """),
            {"id": key, "note": str(exc)},
        )
        return None
    reserved = db.scalar(
        text("""
        UPDATE runs SET execution='submitting', driver_name=:name,
            dispatch_at=clock_timestamp(), lease_until=clock_timestamp()+interval '60 seconds',
            deadline=least(a.expires_at, clock_timestamp()+make_interval(secs => :seconds))
        FROM approvals a WHERE a.run_id=runs.id AND runs.id=:id
          AND a.expires_at > clock_timestamp() RETURNING runs.id
    """),
        {
            "id": key,
            "name": f"spillway-{key}",
            "seconds": run["approved_specification"]["max_runtime_seconds"],
        },
    )
    return storage.read_run(db, key) if reserved else None


def cancel(db: Connection, key: UUID, reason: str) -> dict:
    state = db.scalar(text("SELECT execution FROM runs WHERE id=:id FOR UPDATE"), {"id": key})
    if state is None:
        raise LookupError("Unknown run")
    if state in ("cancelled", "cancellation_requested"):
        return storage.read_run(db, key)
    if state in ("approved", "queued", "proposed"):
        db.execute(
            text("""
            UPDATE runs SET execution='cancelled', cancel_reason=:reason,
                finished_at=clock_timestamp(), metrics='unavailable', correctness='unavailable'
            WHERE id=:id
        """),
            {"id": key, "reason": reason},
        )
    elif state in ACTIVE:
        db.execute(
            text("""
            UPDATE runs SET execution='cancellation_requested', cancel_reason=:reason
            WHERE id=:id
        """),
            {"id": key, "reason": reason},
        )
    else:
        raise ValueError(f"Cannot cancel {state} run")
    return storage.read_run(db, key)
