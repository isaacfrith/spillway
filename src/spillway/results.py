"""Collect terminal runs independently from admission and deadline checks."""

import asyncio
import hashlib
import json
import logging
import subprocess
from pathlib import Path
from uuid import UUID, uuid4

import duckdb
from sqlalchemy import Connection, text

from spillway import logbook, metrics, storage
from spillway.validation import OutputMismatch, validate

log = logging.getLogger(__name__)


def check_output(run: dict) -> tuple[str, int | None]:
    spec = run["approved_specification"]
    snapshot = Path("data/snapshots") / spec["snapshot"]["name"]
    raw = (snapshot / "manifest.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != spec["snapshot"]["manifest_sha256"]:
        raise ValueError("Input manifest changed")
    output = Path(".spillway/results") / str(run["id"]) / uuid4().hex
    output.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["docker", "cp", f"{run['driver_name']}:{spec['output']}", str(output)],
        check=True,
        capture_output=True,
        timeout=120,
    )
    try:
        validate(
            snapshot,
            output,
            spec["environment"].get("cap", 10_000),
            benchmark=run["benchmark"],
            transform=spec.get("imported", {}).get("transform"),
        )
    except OutputMismatch:
        return "failed", None
    return "passed", len(list(output.glob("*.parquet")))


def collect(db: Connection, key: UUID) -> None:
    run = storage.read_run(db, key)
    if run["execution"] not in ("succeeded", "failed", "cancelled"):
        raise ValueError("Only terminal runs can be collected")
    errors = []
    availability, correctness = run["metrics"], run["correctness"]
    output_files = run["output_files"]
    if availability == "pending":
        if not run["application_id"]:
            availability = "unavailable"
            errors.append("No Spark application ID")
        else:
            try:
                raw = metrics.capture(run["application_id"])
                if raw["application"]["name"] != run["driver_name"]:
                    raise ValueError("Unexpected application name")
                summary = metrics.summarize(raw)
                db.execute(
                    text("""
                    INSERT INTO metric_snapshots(run_id, summary, raw)
                    VALUES (:id,:summary,:raw)
                """),
                    {"id": key, "summary": json.dumps(summary), "raw": json.dumps(raw)},
                )
                complete = all(v is not None for v in summary["metrics"].values())
                availability = (
                    "complete" if complete and run["execution"] == "succeeded" else "partial"
                )
            except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError) as exc:
                errors.append(f"History: {type(exc).__name__}")
    if correctness == "pending" and run["execution"] == "succeeded":
        try:
            correctness, output_files = check_output(run)
        except (OSError, ValueError, subprocess.SubprocessError, duckdb.Error) as exc:
            errors.append(f"Validation: {type(exc).__name__}")
    elif correctness == "pending":
        correctness = "unavailable"
    if run["collection_attempts"] >= 4:
        if availability == "pending":
            availability = "unavailable"
        if correctness == "pending":
            correctness = "unavailable"
    db.execute(
        text("""
        UPDATE runs SET metrics=:availability, correctness=:correctness, output_files=:files,
          collection_note=:note, collection_attempts=collection_attempts+1,
          retry_after=clock_timestamp()+make_interval(secs => :delay)
        WHERE id=:id
    """),
        {
            "id": key,
            "availability": availability,
            "correctness": correctness,
            "files": output_files,
            "note": "; ".join(errors) or None,
            "delay": 10 * 2 ** run["collection_attempts"],
        },
    )


def next_result(db: Connection) -> UUID | None:
    key = db.scalar(
        text("""
        SELECT id FROM runs
        WHERE execution IN ('succeeded','failed','cancelled')
          AND (metrics='pending' OR correctness='pending')
          AND (retry_after IS NULL OR retry_after<=clock_timestamp())
        ORDER BY finished_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
    """)
    )
    if key:
        collect(db, key)
    return key


def process() -> None:
    with storage.engine.begin() as db:
        next_result(db)
    with storage.engine.begin() as db:
        logbook.rebuild(db)


async def serve() -> None:
    while True:
        try:
            await asyncio.to_thread(process)
        except Exception:
            log.exception("Results processing failed; execution worker remains independent")
        await asyncio.sleep(10)
