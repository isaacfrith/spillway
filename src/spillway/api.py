"""Local experiment control plane. Only the operator can approve a run."""

import asyncio
import csv
import hashlib
import json
import os
import secrets
import subprocess
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated
from uuid import UUID

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from sqlalchemy import Connection, text
from starlette.concurrency import run_in_threadpool

from spillway import (
    approvals,
    comparison,
    datasets,
    desktop,
    diagnosis,
    jobs,
    logbook,
    plans,
    scheduler,
    storage,
    validation,
    worker,
)
from spillway.domain import WORKLOADS, Experiment, StrictModel, Variant


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    if not desktop.enabled():
        yield
        return
    async with asyncio.TaskGroup() as group:
        task = group.create_task(worker.serve(scheduler.Capacity()))
        try:
            yield
        finally:
            task.cancel()


app = FastAPI(title="Spillway", lifespan=lifespan)
if Path("web/dist").is_dir():
    app.mount("/dashboard", StaticFiles(directory="web/dist", html=True), name="dashboard")
bearer = HTTPBearer(auto_error=False)


class Decision(StrictModel):
    digest: str = Field(pattern="^[0-9a-f]{64}$")
    expires_epoch: int = Field(gt=0, le=253402300799)


class Cancellation(StrictModel):
    reason: str = Field(min_length=1, max_length=500)


def operator(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> None:
    expected = os.environ.get("SPILLWAY_OPERATOR_TOKEN", "")
    if (
        len(expected) < 32
        or credentials is None
        or not secrets.compare_digest(credentials.credentials.encode(), expected.encode())
    ):
        raise HTTPException(403, "Operator approval required")


class Manifest(BaseModel):
    window: str = Field(min_length=1)
    files: dict[str, str] = Field(min_length=1)
    events: int = Field(gt=0)
    sessions: int = Field(gt=0)


def connection() -> Iterator[Connection]:
    with storage.engine.begin() as db:
        yield db


Database = Annotated[Connection, Depends(connection, scope="function")]


def board(db: Connection) -> dict:
    occupied = db.scalar(
        text("SELECT count(*) FROM runs WHERE execution=ANY(:states)"),
        {"states": list(scheduler.ACTIVE)},
    )
    # Include older baselines even when the latest 100 runs are all variants.
    return {"runs": storage.list_runs(db, None), "occupied": occupied, "desktop": desktop.enabled()}


def local_desktop(request: Request) -> None:
    if not desktop.enabled() or request.headers.get("host") != "127.0.0.1:8766":
        raise HTTPException(403, "Desktop mode is disabled")
    if request.method == "POST" and request.headers.get("origin") != "http://127.0.0.1:8766":
        raise HTTPException(403, "Use the local dashboard")


@app.get("/board/{key}/review", dependencies=[Depends(local_desktop)])
def review_desktop(key: UUID, db: Database) -> dict:
    try:
        return desktop.review(db, key, int(time.time()) + 3600)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (OSError, ValueError) as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/board/{key}/start", dependencies=[Depends(local_desktop)])
def start_desktop(key: UUID, decision: Decision, db: Database) -> dict:
    try:
        return desktop.start(db, key, decision.digest, decision.expires_epoch)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/board/{key}/stop", dependencies=[Depends(local_desktop)])
def stop_desktop(key: UUID, db: Database) -> dict:
    try:
        return desktop.stop(db, key)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise HTTPException(409, str(exc)) from exc


def updates() -> Iterator[str]:
    previous = ""
    while True:
        with storage.engine.connect() as db:
            payload = json.dumps(jsonable_encoder(board(db)))
        yield f"data: {payload}\n\n" if payload != previous else ": heartbeat\n\n"
        previous = payload
        time.sleep(3)


@app.get("/board/events")
def events() -> StreamingResponse:
    return StreamingResponse(
        updates(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )


@app.get("/board/options")
def options() -> dict:
    return {
        "snapshots": sorted(
            p.parent.name for p in Path("data/snapshots").glob("events-v1-*/manifest.json")
        ),
        "imports": [
            d for d in datasets.listing() if d["name"].startswith("upload-") and not d.get("issue")
        ],
        "workloads": {
            key: {
                "metric": w.metric,
                "knobs": {name: k.model_dump() for name, k in w.catalogue().knobs.items()},
            }
            for key, w in WORKLOADS.items()
        },
    }


@app.get("/datasets")
def list_datasets() -> list[dict]:
    return datasets.listing()


@app.post("/datasets", status_code=201)
async def import_dataset(
    request: Request,
    name: Annotated[str, Query(pattern=rf"^{datasets.NAME}$")],
    kind: Annotated[str, Query(pattern="^(csv|parquet)$")],
    db: Database,
) -> dict:
    if request.headers.get("content-type") != "application/octet-stream":
        raise HTTPException(415, "Expected a binary file")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > datasets.LIMIT:
            raise HTTPException(413, "Choose a file up to 32 MiB")
        body.extend(chunk)
    await run_in_threadpool(
        db.execute, text("SELECT pg_advisory_xact_lock(47712844, hashtext(:name))"), {"name": name}
    )
    try:
        return await run_in_threadpool(datasets.save, name, kind, bytes(body))
    except (csv.Error, duckdb.Error, UnicodeError) as exc:
        raise HTTPException(
            422, "Check the file format, CSV headers, row widths and size."
        ) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.get("/datasets/{key}")
def inspect_dataset(key: str, db: Database) -> dict:
    try:
        result = datasets.inspect(key)
    except (ValueError, KeyError, OSError, duckdb.Error) as exc:
        raise HTTPException(422, "Cannot verify or profile this snapshot.") from exc
    result["usage"] = [
        dict(r)
        for r in db.execute(
            text("""
        SELECT DISTINCT ON (e.id) e.name,e.benchmark,j.name AS job_name,j.version AS job_version,r.id
        FROM experiments e JOIN runs r ON r.experiment_id=e.id
        LEFT JOIN job_versions j ON j.id=e.job_id WHERE e.snapshot->>'name'=:key
        ORDER BY e.id,r.created_at DESC,r.id DESC
    """),
            {"key": key},
        ).mappings()
    ]
    return result


@app.get("/board/log")
def notebook() -> FileResponse:
    return FileResponse(logbook.LOG, media_type="text/plain")


def snapshot_info(name: str) -> dict:
    root = Path("data/snapshots").resolve()
    path = (root / name / "manifest.json").resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise HTTPException(404, "Unknown snapshot")
    raw = path.read_bytes()
    try:
        manifest = Manifest.model_validate_json(raw)
    except ValueError as exc:
        raise HTTPException(422, "Invalid snapshot manifest") from exc
    return {
        "name": name,
        "window": manifest.window,
        "manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "manifest": json.loads(raw),
    }


def source_revision() -> str:
    if subprocess.check_output(["git", "status", "--porcelain", "--", "benchmarks", "catalog"]):
        raise HTTPException(409, "Commit benchmark and catalogue changes before proposing")
    return subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()


@app.post("/experiments", status_code=201)
def create(request: Experiment, db: Database) -> dict:
    return storage.baseline(
        db,
        request.name,
        snapshot_info(request.snapshot),
        source_revision(),
        WORKLOADS[request.benchmark].catalogue(),
        request.benchmark,
    )


@app.get("/jobs")
def job_list(db: Database) -> list[dict]:
    return [
        dict(row)
        for row in db.execute(
            text("""
        SELECT id,name,version,sha256,created_at,transform,issue FROM job_versions
        ORDER BY created_at DESC,id
    """)
        ).mappings()
    ]


@app.post("/jobs/validate")
def inspect_job(request: jobs.Source, snapshot: str | None = None) -> dict:
    result = jobs.inspect(request.source)
    sample = Path("data/snapshots/events-v1-tiny-42-128")
    if not result["transform"] or (not snapshot and not (sample / "manifest.json").is_file()):
        return result
    try:
        with datasets.connect() as db:
            datasets.open_input(db, datasets.manifest(snapshot or sample.name))
            plan = jobs.Transform.model_validate(result["transform"])
            datasets.compatible(db, plan)
            validation.reference_groups(db, plan)
            counts = (
                db.execute(
                    """
                SELECT count(*),count(*) FILTER(WHERE event_type = ?),
                       (SELECT count(*) FROM expected) FROM events
            """,
                    [plan.event_type],
                ).fetchone()
                if plan.event_type
                else db.execute("""
                SELECT count(*),count(*),(SELECT count(*) FROM expected) FROM events
            """).fetchone()
            )
            assert counts
            rows = db.execute("FROM expected ORDER BY ALL LIMIT 5")
            result["preview"] = {
                "counts": {"input": counts[0], "filtered": counts[1], "groups": counts[2]},
                "columns": [col[0] for col in rows.description],
                "rows": rows.fetchall(),
                "snapshot": snapshot or sample.name,
            }
    except ValueError as exc:
        result["preview_issue"] = str(exc)
    except (KeyError, OSError, duckdb.Error):
        result["preview_issue"] = "Preview unavailable. Check the snapshot, column names and types."
    return result


@app.post("/jobs", status_code=201)
def register_job(request: jobs.Registration, db: Database) -> dict:
    return jobs.register(db, request)


@app.get("/jobs/{key}")
def read_job(key: UUID, db: Database) -> dict:
    try:
        return jobs.get(db, key)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.post("/jobs/{key}/experiments", status_code=201)
def job_experiment(key: UUID, request: datasets.JobExperiment, db: Database) -> dict:
    try:
        job = jobs.frozen(db, key)
        snapshot = (
            datasets.manifest(request.snapshot)
            if request.snapshot.startswith("upload-")
            else snapshot_info(request.snapshot)
        )
        with datasets.connect() as reader:
            datasets.open_input(reader, snapshot)
            datasets.compatible(reader, jobs.Transform.model_validate(job["transform"]))
    except (OSError, KeyError, duckdb.Error) as exc:
        raise HTTPException(422, "Cannot verify snapshot") from exc
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return storage.baseline(
        db,
        request.name,
        snapshot,
        source_revision(),
        WORKLOADS["transform"].catalogue(),
        "transform",
        key,
    )


@app.post("/plans", status_code=201)
def prepare_plan(request: plans.Plan, db: Database) -> dict:
    try:
        return plans.prepare(db, request, snapshot_info(request.snapshot), source_revision())
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.get("/plans/{plan_id}")
def show_plan(plan_id: UUID, db: Database) -> dict:
    try:
        return plans.show(db, plan_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/plans/{plan_id}/review")
def review_plan(
    plan_id: UUID, db: Database, expires_epoch: Annotated[int, Query(gt=0, le=253402300799)]
) -> dict:
    try:
        return plans.review(db, plan_id, expires_epoch)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/plans/{plan_id}/start", dependencies=[Depends(operator)])
def start_plan(plan_id: UUID, decision: Decision, db: Database) -> dict:
    try:
        return plans.start(db, plan_id, decision.digest, decision.expires_epoch)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (OSError, ValueError) as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/plans/{plan_id}/cancel", dependencies=[Depends(operator)])
def cancel_plan(plan_id: UUID, request: Cancellation, db: Database) -> dict:
    try:
        return scheduler.cancel_plan(db, plan_id, request.reason)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/runs")
def runs(db: Database, limit: Annotated[int, Query(ge=1, le=100)] = 20) -> list[dict]:
    return storage.list_runs(db, limit)


@app.get("/runs/{run_id}")
def show(run_id: UUID, db: Database) -> dict:
    try:
        return storage.read_run(db, run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/runs/{run_id}/compare")
def compare(run_id: UUID, db: Database) -> dict:
    try:
        return comparison.compare(db, run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.post("/log/rebuild", dependencies=[Depends(operator)])
def rebuild(db: Database) -> dict:
    try:
        return {"changed": logbook.rebuild(db)}
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        raise HTTPException(409, "Check notebook edits and local Git status") from exc


@app.get("/runs/{run_id}/diagnosis")
def diagnose(run_id: UUID, db: Database) -> dict:
    try:
        return diagnosis.diagnose(db, run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/runs/{run_id}/suggestions", status_code=201)
def suggest(run_id: UUID, request: diagnosis.Suggestion, db: Database) -> dict:
    try:
        return diagnosis.suggest(db, run_id, request)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.post("/runs/{run_id}/variants", status_code=201)
def propose(run_id: UUID, request: Variant, db: Database) -> dict:
    try:
        return storage.propose(db, run_id, request)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.post("/runs/{run_id}/repeat", status_code=201)
def repeat(run_id: UUID, db: Database) -> dict:
    try:
        return storage.repeat(db, run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/runs/{run_id}/review")
def review(
    run_id: UUID, db: Database, expires_epoch: Annotated[int, Query(gt=0, le=253402300799)]
) -> dict:
    try:
        return approvals.review(db, show(run_id, db), expires_epoch)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/runs/{run_id}/approve", dependencies=[Depends(operator)])
def approve(run_id: UUID, decision: Decision, db: Database) -> dict:
    try:
        return approvals.approve(db, run_id, decision.digest, decision.expires_epoch)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    except OSError as exc:
        raise HTTPException(409, "Approval inputs unavailable") from exc


@app.post("/runs/{run_id}/queue")
def queue(run_id: UUID, db: Database) -> dict:
    try:
        return approvals.enqueue(db, run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    except OSError as exc:
        raise HTTPException(409, "Queue inputs unavailable") from exc


@app.post("/runs/{run_id}/cancel", dependencies=[Depends(operator)])
def cancel(run_id: UUID, request: Cancellation, db: Database) -> dict:
    try:
        return scheduler.cancel(db, run_id, request.reason)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
