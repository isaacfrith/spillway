"""Local human confirmation for standalone runs and a baseline/variant pair."""

import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from threading import Lock
from uuid import UUID

from sqlalchemy import Connection, text

from spillway import approvals, plans, scheduler, storage

_prompt = Lock()
_script = """
on run argv
    set response to display dialog (item 1 of argv) with title "Spillway" buttons {"Cancel", "Confirm"} default button "Cancel" cancel button "Cancel" giving up after 90
    if (gave up of response) is false and (button returned of response) is "Confirm" then return "confirmed"
end run
"""


def enabled() -> bool:
    return sys.platform == "darwin" and os.getenv("SPILLWAY_DESKTOP") == "1"


def confirm(message: str) -> None:
    if not enabled() or not _prompt.acquire(blocking=False):
        raise ValueError("Desktop approval unavailable or another prompt is open")
    try:
        result = subprocess.run(
            ["/usr/bin/osascript", "-e", _script, "--", message],
            text=True,
            capture_output=True,
            timeout=100,
            check=False,
        )
        if result.returncode or result.stdout.strip() != "confirmed":
            raise ValueError("No confirmation received. Nothing changed.")
    finally:
        _prompt.release()


def review(db: Connection, key: UUID, expires: int) -> dict:
    run = storage.read_run(db, key)
    if run["execution"] != "proposed":
        raise ValueError("Run is no longer proposed")
    if db.scalar(text("SELECT plan_id FROM plan_members WHERE run_id=:id"), {"id": key}):
        raise ValueError("Use the plan review for this run")
    if run["parent_id"]:
        parent = storage.read_run(db, run["parent_id"])
        if parent["execution"] == "proposed" and not parent["parent_id"]:
            if db.scalar(text("SELECT id FROM plans WHERE id=:id"), {"id": run["experiment_id"]}):
                raise ValueError("The parent belongs to an existing plan")
            return plans.describe(db, [parent, run], expires, 1, 1)
        if (parent["execution"], parent["correctness"], parent["metrics"]) != (
            "succeeded",
            "passed",
            "complete",
        ):
            raise ValueError(
                "Wait for a successful parent with verified output and complete metrics"
            )
    return approvals.review(db, run, expires)


def start(db: Connection, key: UUID, digest: str, expires: int) -> dict:
    decision = review(db, key, expires)
    if decision["digest"] != digest or not 0 < expires - time.time() <= 10800:
        raise ValueError("Review changed or expired. Reopen the review.")
    members = decision["envelope"].get("runs", [decision])
    specs = [m["envelope"] for m in members]
    last = specs[-1]
    ids = [UUID(s["run"]) for s in specs]
    deadline = datetime.fromtimestamp(expires, UTC).isoformat()
    confirm(
        f"Approve and queue {len(ids)} Spark run(s)?\n"
        + "\n".join(str(i) for i in ids)
        + f"\n{last['job']}\n{last['snapshot']['name']}\n{last['settings']}\n"
        + f"30 min per run. Deadline: {deadline}\nReview digest: {digest}"
    )
    if len(ids) == 1:
        approvals.approve(db, key, digest, expires)
        approvals.enqueue(db, key)
    else:
        plan = UUID(last["experiment"])
        for member in ids:
            state = db.scalar(
                text("SELECT execution FROM runs WHERE id=:id FOR UPDATE"), {"id": member}
            )
            if state != "proposed":
                raise ValueError("Proposals changed during confirmation")
        db.execute(
            text("INSERT INTO plans(id,slots,failure_limit) VALUES (:plan,1,1)"), {"plan": plan}
        )
        db.execute(
            text("INSERT INTO plan_members(plan_id,ordinal,run_id) VALUES (:plan,:n,:id)"),
            [{"plan": plan, "n": n, "id": i} for n, i in enumerate(ids)],
        )
        plans.start(db, plan, digest, expires)
    return {"queued": ids}


def stop(db: Connection, key: UUID) -> dict:
    run = storage.read_run(db, key)
    plan = db.scalar(text("SELECT plan_id FROM plan_members WHERE run_id=:id"), {"id": key})
    target = f"all unfinished runs in plan {plan}" if plan else f"run {run['id']}"
    confirm(f"Stop {target}? Completed runs and outputs will be retained.")
    if plan:
        return scheduler.cancel_plan(db, plan, "Stopped from dashboard")
    return scheduler.cancel(db, key, "Stopped from dashboard")
