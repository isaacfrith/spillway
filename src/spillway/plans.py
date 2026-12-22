"""A bounded round: one baseline followed by independent sibling variants."""

import hashlib
import json
from uuid import UUID

from pydantic import Field
from sqlalchemy import Connection, text

from spillway import approvals, storage
from spillway.domain import WORKLOADS, Experiment, Variant


class Plan(Experiment):
    slots: int = Field(ge=1, le=2)
    failure_limit: int = Field(ge=1, le=6)
    variants: list[Variant] = Field(min_length=1, max_length=5)


def prepare(db: Connection, request: Plan, snapshot: dict, revision: str) -> dict:
    catalogue = WORKLOADS[request.benchmark].catalogue()
    baseline = storage.baseline(db, request.name, snapshot, revision, catalogue, request.benchmark)
    key = baseline["experiment_id"]
    db.execute(
        text("INSERT INTO plans(id,slots,failure_limit) VALUES (:id,:slots,:failures)"),
        {"id": key, "slots": request.slots, "failures": request.failure_limit},
    )
    runs = [baseline]
    for variant in request.variants:
        child = storage.propose(db, baseline["id"], variant)
        if any(run["settings"] == child["settings"] for run in runs):
            raise ValueError("Duplicate variant; use a separate repeat proposal")
        runs.append(child)
    db.execute(
        text("INSERT INTO plan_members(plan_id,ordinal,run_id) VALUES (:id,:ordinal,:run)"),
        [{"id": key, "ordinal": i, "run": r["id"]} for i, r in enumerate(runs)],
    )
    return show(db, key)


def progress(runs: list[dict]) -> dict:
    """Count overlapping driver reservations, including unresolved submissions."""
    events = []
    for row in runs:
        if row["dispatch_at"]:
            events.append((row["dispatch_at"], 1))
            if row["finished_at"]:
                events.append((row["finished_at"], -1))
    peak = active = 0
    for _, delta in sorted(events):
        active += delta
        peak = max(peak, active)
    return {
        "total": len(runs),
        "dispatched": sum(bool(row["dispatch_at"]) for row in runs),
        "peak_reservations": peak,
        "validated": sum(
            row["execution"] == "succeeded"
            and row["correctness"] == "passed"
            and row["metrics"] == "complete"
            for row in runs
        ),
        "cancelled": sum(row["execution"] == "cancelled" for row in runs),
        "failed": sum(
            row["execution"] in ("failed", "rejected") or row["correctness"] == "failed"
            for row in runs
        ),
    }


def show(db: Connection, key: UUID) -> dict:
    plan = (
        db.execute(
            text("""
        SELECT p.*,e.name,e.benchmark,e.source_revision,e.snapshot,a.approved_at,a.expires_at,a.digest
        FROM plans p JOIN experiments e USING(id)
        LEFT JOIN plan_approvals a ON a.plan_id=p.id WHERE p.id=:id
    """),
            {"id": key},
        )
        .mappings()
        .one_or_none()
    )
    if not plan:
        raise LookupError("Unknown plan")
    members = db.execute(
        text("""
        SELECT m.ordinal,r.id,r.execution,r.correctness,r.metrics,r.cancel_reason,
               r.dispatch_at,r.finished_at,r.application_id,s.changed_key,s.settings,
               s.hypothesis,s.prediction,r.execution_note,r.collection_note,
               r.output_files, ms.summary->'metrics' AS measurements
        FROM plan_members m JOIN runs r ON r.id=m.run_id
        JOIN specifications s ON s.id=r.specification_id
        LEFT JOIN metric_snapshots ms ON ms.run_id=r.id
        WHERE m.plan_id=:id ORDER BY m.ordinal
    """),
        {"id": key},
    ).mappings()
    runs = [dict(row) for row in members]
    return {**plan, "runs": runs, "progress": progress(runs)}


def review(db: Connection, key: UUID, expires: int) -> dict:
    plan = show(db, key)
    if plan["approved_at"] or any(r["execution"] != "proposed" for r in plan["runs"]):
        raise ValueError("Plan is no longer awaiting approval")
    return describe(
        db,
        [storage.read_run(db, r["id"]) for r in plan["runs"]],
        expires,
        plan["slots"],
        plan["failure_limit"],
    )


def describe(
    db: Connection, runs: list[dict], expires: int, slots: int, failure_limit: int
) -> dict:
    members = [approvals.review(db, r, expires) for r in runs]
    envelope = {
        "plan_id": str(runs[0]["experiment_id"]),
        "slots": slots,
        "failure_limit": failure_limit,
        "max_runs": len(members),
        "expires_epoch": expires,
        "runs": members,
    }
    digest = hashlib.sha256(json.dumps(envelope, sort_keys=True, separators=(",", ":")).encode())
    return {"digest": digest.hexdigest(), "envelope": envelope}


def start(db: Connection, key: UUID, digest: str, expires: int) -> dict:
    """Approve and queue the exact reviewed set in one database transaction."""
    db.execute(text("SELECT id FROM plans WHERE id=:key FOR UPDATE"), {"key": key})
    decision = review(db, key, expires)
    if decision["digest"] != digest:
        raise ValueError("Review digest does not match the plan and deadline")
    for member in decision["envelope"]["runs"]:
        run_id = UUID(member["envelope"]["run"])
        approvals.approve(db, run_id, member["digest"], expires, plan_id=key)
    # Each member just passed the approval checks. Dispatch will verify again.
    inserted = db.scalar(
        text("""
        INSERT INTO plan_approvals(plan_id,digest,expires_at)
        SELECT :key,:digest,to_timestamp(:expires) WHERE to_timestamp(:expires)>clock_timestamp()
        RETURNING plan_id
    """),
        {"key": key, "digest": digest, "expires": expires},
    )
    if not inserted:
        raise ValueError("Plan expired during review")
    db.execute(
        text("""
        UPDATE runs SET execution='queued' FROM plan_members m
        WHERE m.plan_id=:key AND runs.id=m.run_id AND runs.execution='approved'
    """),
        {"key": key},
    )
    return show(db, key)


def admission(db: Connection, plan_id: UUID) -> str:
    """Return ready, wait or the reason for closing admission."""
    plan = show(db, plan_id)
    if not plan["approved_at"]:
        return "wait"
    baseline, *siblings = plan["runs"]
    if baseline["execution"] in ("cancelled", "failed", "rejected"):
        return "baseline did not succeed"
    if baseline["execution"] == "queued":
        return "ready"
    if baseline["execution"] != "succeeded" or "pending" in (
        baseline["correctness"],
        baseline["metrics"],
    ):
        return "wait"
    if baseline["correctness"] != "passed" or baseline["metrics"] != "complete":
        return "baseline evidence incomplete or incorrect"
    if sum(bool(r["dispatch_at"]) and not r["finished_at"] for r in siblings) >= plan["slots"]:
        return "wait"
    finished = sorted((r for r in siblings if r["finished_at"]), key=lambda r: r["finished_at"])
    failures = 0
    for row in finished:
        if row["execution"] == "succeeded" and row["correctness"] == "pending":
            return "wait"
        if row["execution"] != "succeeded" or row["correctness"] in ("failed", "unavailable"):
            failures += 1
        elif row["correctness"] == "passed":
            failures = 0
        if failures >= plan["failure_limit"]:
            return "consecutive failure limit reached"
    return "ready"
