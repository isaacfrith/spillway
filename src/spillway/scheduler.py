"""PostgreSQL admission control and run lifecycle."""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import Connection, text

from spillway import approvals, plans, storage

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


def next_candidate(db: Connection, active: list[dict]) -> UUID | None:
    # Keep a single-slot plan and every baseline exclusive within Spillway.
    for row in active:
        if db.scalar(
            text("""
            SELECT EXISTS(SELECT 1 FROM plan_members m JOIN plans p ON p.id=m.plan_id
                WHERE m.run_id=:id AND (m.ordinal=0 OR p.slots=1))
        """),
            {"id": row["id"]},
        ):
            return None
    candidates = db.execute(
        text("""
        SELECT r.id, m.plan_id, m.ordinal, p.slots
        FROM runs r LEFT JOIN plan_members m ON m.run_id=r.id
        LEFT JOIN plans p ON p.id=m.plan_id
        WHERE r.execution='queued' ORDER BY r.created_at,m.ordinal,r.id
    """)
    ).mappings()
    checked = set()
    for candidate in candidates:
        plan = candidate["plan_id"]
        if plan:
            if plan in checked:
                continue
            checked.add(plan)
            gate = plans.admission(db, plan)
            if gate == "wait":
                continue
            if gate != "ready":
                db.execute(
                    text("""
                    UPDATE runs SET execution='cancelled', cancel_reason=:reason,
                      correctness='unavailable', metrics='unavailable', finished_at=clock_timestamp()
                    FROM plan_members m WHERE m.run_id=runs.id AND m.plan_id=:plan
                    AND runs.execution='queued'
                """),
                    {"reason": gate, "plan": plan},
                )
                continue
            if active and (candidate["ordinal"] == 0 or candidate["slots"] == 1):
                continue
        key = db.scalar(
            text("""
            SELECT id FROM runs WHERE id=:id AND execution='queued' FOR UPDATE SKIP LOCKED
        """),
            {"id": candidate["id"]},
        )
        if key:
            return key
    return None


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
    key = next_candidate(db, active)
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


def cancel_plan(db: Connection, key: UUID, reason: str) -> dict:
    """Serialize cancellation with both admission and operator approval."""
    db.execute(text("SELECT pg_advisory_xact_lock(47712841)"))
    db.execute(text("SELECT id FROM plans WHERE id=:key FOR UPDATE"), {"key": key})
    plan = plans.show(db, key)
    for member in plan["runs"]:
        state = db.scalar(
            text("SELECT execution FROM runs WHERE id=:id FOR UPDATE"), {"id": member["id"]}
        )
        if state in (*ACTIVE, "proposed", "approved", "queued"):
            cancel(db, member["id"], reason)
    return plans.show(db, key)
