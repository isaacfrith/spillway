"""Local experiment control plane. Only the operator can approve a run."""

import asyncio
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

from spillway import (
    approvals,
    comparison,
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
from spillway.domain import WORKLOADS, Experiment, ExperimentInput, StrictModel, Variant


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
        "snapshots": sorted(p.parent.name for p in Path("data/snapshots").glob("*/manifest.json")),
        "workloads": {
            key: {
                "metric": w.metric,
                "knobs": {name: k.model_dump() for name, k in w.catalogue().knobs.items()},
            }
            for key, w in WORKLOADS.items()
        },
    }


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
def inspect_job(request: jobs.Source) -> dict:
    result = jobs.inspect(request.source)
    sample = Path("data/snapshots/events-v1-tiny-42-128")
    if not result["transform"] or not (sample / "manifest.json").is_file():
        return result
    try:
        manifest = json.loads((sample / "manifest.json").read_text())
        paths = validation.verified_files(sample, manifest)
        with duckdb.connect(config={"threads": 1, "memory_limit": "256MB"}) as db:
            db.read_parquet(paths).create_view("events")
            validation.reference_groups(db, jobs.Transform.model_validate(result["transform"]))
            rows = db.execute("FROM expected ORDER BY ALL LIMIT 5")
            result["preview"] = {
                "columns": [col[0] for col in rows.description],
                "rows": rows.fetchall(),
                "snapshot": sample.name,
            }
    except (ValueError, KeyError, OSError, duckdb.Error):
        result["preview_issue"] = "Check the tiny snapshot and its file checksums."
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
def job_experiment(key: UUID, request: ExperimentInput, db: Database) -> dict:
    try:
        jobs.frozen(db, key)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return storage.baseline(
        db,
        request.name,
        snapshot_info(request.snapshot),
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
