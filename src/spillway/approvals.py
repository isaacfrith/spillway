"""Bind an operator's decision to one run and an absolute UTC deadline."""

import hashlib
import json
from pathlib import Path
from uuid import UUID

from sqlalchemy import Connection, text

from spillway import jobs, storage
from spillway.domain import WORKLOADS
from spillway.validation import verified_files
from spillway.worktrees import checkout


def review(db: Connection, run: dict, expires: int) -> dict:
    snapshot = run["snapshot"]
    workload = WORKLOADS[run["benchmark"]]
    catalogue = workload.catalogue()
    if catalogue.digest != run["catalogue_digest"]:
        raise ValueError("Catalogue changed since proposal")
    change = None
    if run["parent_id"]:
        parent = storage.read_run(db, run["parent_id"])
        key, settings = catalogue.derive(parent["settings"], run["settings"])
        if key != run["changed_key"] or settings != run["settings"]:
            raise ValueError("Variant differs from its declared change")
        change = {"key": key, "from": parent["settings"][key], "to": settings[key]}
    elif run["settings"] != catalogue.defaults():
        raise ValueError("Unexpected baseline settings")
    envelope = {
        "run": str(run["id"]),
        "experiment": str(run["experiment_id"]),
        "specification": str(run["specification_id"]),
        "parent": str(run["parent_id"]) if run["parent_id"] else None,
        "revision": run["source_revision"],
        "catalogue_sha256": catalogue.digest,
        "snapshot": snapshot,
        "settings": run["settings"],
        "change": change,
        "hypothesis": run["hypothesis"],
        "prediction": run["prediction"],
        "output": f"/outputs/{run['experiment_id']}/{run['id']}",
        "job": workload.job,
        "environment": {
            "image": "apache/spark:3.5.5-scala2.12-java17-python3-ubuntu",
            "executor_cores": 2,
            "executor_count": 1,
            "executor_memory_mib": 512,
            "driver_memory_mib": 1024,
            "cap": 10_000,
            "timezone": "UTC",
            "adaptive_coalescing": False,
            "window_group_limit_threshold": 10_000,
        },
        "max_runtime_seconds": 1800,
        "expires_epoch": expires,
    }
    if run["benchmark"] != "sessionize":
        env = envelope["environment"]
        del env["cap"], env["window_group_limit_threshold"]
        if run["benchmark"] == "transform":
            envelope["imported"] = jobs.frozen(db, run["job_id"])
        else:
            env["shuffle_partitions"] = 32
        if run["benchmark"] == "join":
            env["static_broadcast_threshold"] = -1
            env["adaptive_enabled"] = True
    raw = json.dumps(envelope, sort_keys=True, separators=(",", ":")).encode()
    return {"digest": hashlib.sha256(raw).hexdigest(), "envelope": envelope}


def _lock(db: Connection, run_id: UUID, expected: str) -> dict:
    db.execute(text("SELECT id FROM runs WHERE id=:id FOR UPDATE"), {"id": run_id})
    run = storage.read_run(db, run_id)
    if run["execution"] != expected:
        raise ValueError(f"Expected {expected}, found {run['execution']}")
    # Repeats share a checkout, even though each requires its own approval.
    db.execute(
        text("SELECT id FROM specifications WHERE id=:id FOR UPDATE"),
        {"id": run["specification_id"]},
    )
    return run


def _verify(run: dict, *, create: bool) -> None:
    snapshot = run["snapshot"]
    path = Path("data/snapshots") / snapshot["name"]
    raw = (path / "manifest.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != snapshot["manifest_sha256"]:
        raise ValueError("Manifest has changed")
    verified_files(path, snapshot["manifest"])
    root = checkout(run, create=create)
    workload = WORKLOADS[run["benchmark"]]
    if workload.catalogue(root).digest != run["catalogue_digest"]:
        raise ValueError("Checkout catalogue differs from proposal")
    if not (root / workload.job).is_file():
        raise ValueError("Missing benchmark in worktree")


def approve(
    db: Connection, run_id: UUID, digest: str, expires: int, *, plan_id: UUID | None = None
) -> dict:
    run = _lock(db, run_id, "proposed")
    membership = db.scalar(
        text("SELECT plan_id FROM plan_members WHERE run_id=:id"), {"id": run_id}
    )
    if membership != plan_id:
        raise ValueError("Review this run as part of its plan")
    reviewed = review(db, run, expires)
    if digest != reviewed["digest"]:
        raise ValueError("Review digest does not match this run and deadline")
    if not db.scalar(
        text(
            "SELECT to_timestamp(:end) BETWEEN clock_timestamp() AND clock_timestamp() + interval '3 hours'"
        ),
        {"end": expires},
    ):
        raise ValueError("Deadline must be within the next three hours")
    _verify(run, create=True)
    saved = db.scalar(
        text("""
            INSERT INTO approvals(run_id,digest,envelope,approved_by,expires_at)
            SELECT :id,:digest,:body,'local-operator',to_timestamp(:end)
            WHERE to_timestamp(:end) > clock_timestamp()
            RETURNING run_id
        """),
        {"id": run_id, "digest": digest, "body": json.dumps(reviewed["envelope"]), "end": expires},
    )
    if not saved:
        raise ValueError("Approval expired during verification")
    db.execute(text("UPDATE runs SET execution='approved' WHERE id=:id"), {"id": run_id})
    return storage.read_run(db, run_id)


def verify_approval(db: Connection, run: dict) -> None:
    envelope = run["approved_specification"]
    if not envelope or run["expires_at"] <= db.scalar(text("SELECT clock_timestamp()")):
        raise ValueError("Missing or expired approval")
    if review(db, run, envelope["expires_epoch"]) != {
        "digest": run["approval_digest"],
        "envelope": envelope,
    }:
        raise ValueError("Missing, stale or expired approval")
    _verify(run, create=False)


def enqueue(db: Connection, run_id: UUID) -> dict:
    run = _lock(db, run_id, "approved")
    verify_approval(db, run)
    queued = db.scalar(
        text("""
            UPDATE runs SET execution='queued' FROM approvals a
            WHERE runs.id=:id AND a.run_id=runs.id AND a.expires_at>clock_timestamp()
            RETURNING runs.id
        """),
        {"id": run_id},
    )
    if not queued:
        raise ValueError("Approval expired during verification")
    return storage.read_run(db, run_id)
