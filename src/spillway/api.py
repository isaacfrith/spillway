"""Loopback-only proposal API. Execution and approval are deliberately absent."""

import hashlib
import json
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import Connection

from spillway import storage
from spillway.domain import Catalogue, Experiment, Variant

app = FastAPI(title="Spillway proposals")


class Manifest(BaseModel):
    window: str = Field(min_length=1)
    files: dict[str, str] = Field(min_length=1)
    events: int = Field(gt=0)
    sessions: int = Field(gt=0)


def connection() -> Iterator[Connection]:
    with storage.engine.begin() as db:
        yield db


Database = Annotated[Connection, Depends(connection, scope="function")]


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
        db, request.name, snapshot_info(request.snapshot), source_revision(), Catalogue.load()
    )


@app.get("/runs")
def runs(db: Database, limit: Annotated[int, Query(ge=1, le=100)] = 20) -> list[dict]:
    return storage.list_runs(db, limit)


@app.get("/runs/{run_id}")
def show(run_id: UUID, db: Database) -> dict:
    try:
        return storage.read_run(db, run_id)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.post("/runs/{run_id}/variants", status_code=201)
def propose(run_id: UUID, request: Variant, db: Database) -> dict:
    try:
        return storage.propose(db, run_id, request, Catalogue.load())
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
