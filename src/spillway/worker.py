"""Local scheduler. A claim is committed before Docker can see the run."""

import argparse
import asyncio
import logging
import subprocess
import time
from typing import Protocol
from uuid import UUID

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from spillway import results, scheduler, storage
from spillway.runner import DockerRunner, Observation, master
from spillway.scheduler import Capacity

log = logging.getLogger(__name__)


class Runner(Protocol):
    def launch(self, run: dict) -> None: ...

    def inspect(self, run: dict, *, stop: bool) -> Observation: ...


def reconcile(db: Connection, key: UUID, runner: Runner, *, initial: bool = False) -> None:
    """Only the process returning from claim may launch. Recovery observes existing drivers."""
    db.execute(text("SELECT id FROM runs WHERE id=:id FOR UPDATE"), {"id": key})
    run = storage.read_run(db, key)
    if run["execution"] not in scheduler.ACTIVE:
        return
    if not run["driver_name"] or not run["deadline"]:
        return
    if (
        not initial
        and run["execution"] == "submitting"
        and run["lease_until"]
        and time.time() < min(run["lease_until"], run["deadline"]).timestamp()
    ):
        # A different worker may be between committing the reservation and launch.
        return
    reason = run["cancel_reason"]
    if time.time() >= run["deadline"].timestamp() and not reason:
        reason = "Wall-clock deadline reached"
    note = None
    app_id = run["application_id"]
    finished = None
    status = "reconciliation_required"
    try:
        if initial and run["execution"] in ("submitting", "cancellation_requested"):
            if reason:
                # No external side effect has occurred yet.
                status = "cancelled"
                note = "Cancelled before submission"
                observed = None
            else:
                runner.launch(run)
                observed = runner.inspect(run, stop=False)
        else:
            observed = runner.inspect(run, stop=bool(reason))
        if observed is not None:
            app_id = observed.application_id or app_id
            if observed.state == "exited" and observed.finished_at is not None:
                finished = observed.finished_at
                if (
                    reason == "Wall-clock deadline reached"
                    and finished < run["deadline"]
                    and observed.exit_code == 0
                ):
                    reason = None
                if finished >= run["deadline"]:
                    reason = reason or "Driver exceeded deadline"
                if observed.exit_code == 124:
                    reason = reason or "Driver timeout"
                status = (
                    "cancelled" if reason else "succeeded" if observed.exit_code == 0 else "failed"
                )
                note = f"Driver exit code {observed.exit_code}"
            elif observed.state == "running":
                status = "cancellation_requested" if reason else "running"
            else:
                status = "reconciliation_required"
                note = "Waiting for Spark to release the application"
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError) as exc:
        status = "reconciliation_required"
        note = f"Unconfirmed driver state: {type(exc).__name__}"
        log.warning("%s: %s", key, note)
    if status != run["execution"]:
        log.info("%s: %s -> %s", key, run["execution"], status)
    db.execute(
        text("""
        UPDATE runs SET execution=:state, application_id=:app, cancel_reason=:reason,
            execution_note=:note,
            finished_at=CASE WHEN :terminal THEN coalesce(:finished,clock_timestamp()) END,
            lease_until=CASE WHEN NOT :terminal THEN clock_timestamp()+interval '60 seconds' END,
            correctness=CASE WHEN :invalid THEN 'unavailable' ELSE correctness END
        WHERE id=:id
    """),
        {
            "id": key,
            "state": status,
            "app": app_id,
            "note": note,
            "reason": reason,
            "terminal": status not in scheduler.ACTIVE,
            "finished": finished,
            "invalid": status in ("cancelled", "failed"),
        },
    )


def tick(runner: Runner, capacity: Capacity) -> None:
    with storage.engine.begin() as db:
        storage.recover_expired(db)
        ids = scheduler.active_ids(db)
    for key in ids:
        with storage.engine.begin() as db:
            reconcile(db, key, runner)
    if capacity.slots <= len(ids):
        return
    cluster = master()
    if cluster["status"] != "ALIVE" or not any(
        w["state"] == "ALIVE" and w["coresfree"] >= 2 and w["memoryfree"] >= 512
        for w in cluster["workers"]
    ):
        return
    # Include submitted applications which have not registered with Spark yet.
    available = Capacity(
        slots=capacity.slots,
        cores=min(capacity.cores, cluster["cores"]),
        driver_mib=capacity.driver_mib,
        executor_mib=min(capacity.executor_mib, cluster["memory"]),
    )
    with storage.engine.begin() as db:
        run = scheduler.claim(db, available)
    if run:
        log.info("Reserved %s until %s", run["driver_name"], run["deadline"])
        with storage.engine.begin() as db:
            reconcile(db, run["id"], runner, initial=True)


async def serve(capacity: Capacity) -> None:
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(results.serve())
        tasks.create_task(dispatch(capacity))


async def dispatch(capacity: Capacity) -> None:
    runner = DockerRunner()
    while True:
        try:
            await asyncio.to_thread(tick, runner, capacity)
        except (SQLAlchemyError, OSError, ValueError):
            log.exception("Worker tick failed; retained claims will be reconciled")
        await asyncio.sleep(2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local Spillway execution worker")
    parser.add_argument("--dispatch", action="store_true", help="Enable live Spark submissions")
    parser.add_argument("--slots", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    if not args.dispatch:
        parser.error("Live submission disabled. Explicit --dispatch required.")
    logging.basicConfig(level=logging.INFO)
    asyncio.run(
        serve(Capacity(slots=args.slots, cores=args.slots * 2, driver_mib=args.slots * 1024))
    )


if __name__ == "__main__":
    main()
