"""Translate a small PySpark expression grammar to data. Never execute user source."""

import ast
import hashlib
import json
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import ConfigDict, Field, ValidationError, field_validator
from sqlalchemy import Connection, text

from spillway.domain import StrictModel

type Dimension = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")]
type EventType = Literal["play", "pause", "seek", "heartbeat", "stop"]


class Source(StrictModel):
    model_config = ConfigDict(str_strip_whitespace=False)
    source: str = Field(min_length=1, max_length=65536, pattern=r"^[^\x00]+$")

    @field_validator("source")
    @classmethod
    def bounded(cls, value: str) -> str:
        if not value.strip() or len(value.encode()) > 65536:
            raise ValueError("Provide a non-empty UTF-8 script up to 64 KiB")
        return value


class Registration(Source):
    name: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9 _.-]{0,79}$")


class Transform(StrictModel):
    model_config = ConfigDict(str_strip_whitespace=False)
    keys: list[Dimension] = Field(min_length=1, max_length=3)
    event_type: EventType | None
    total: Literal["playback_position_ms", "event_id"] | None

    @field_validator("keys")
    @classmethod
    def distinct(cls, keys: list[Dimension]) -> list[Dimension]:
        if len(set(keys)) != len(keys):
            raise ValueError("Group columns must be distinct")
        return keys


def translate(source: str) -> Transform:
    try:
        tree = ast.parse(source)
    except (SyntaxError, RecursionError, ValueError) as exc:
        raise ValueError("Cannot parse Python source. Check syntax and nesting.") from exc
    match tree.body:
        case [
            ast.FunctionDef(
                name="transform",
                args=ast.arguments(
                    posonlyargs=[],
                    args=[ast.arg(arg="events", annotation=None)],
                    vararg=None,
                    kwonlyargs=[],
                    kwarg=None,
                    defaults=[],
                ),
                body=[ast.Return(value=expr)],
                decorator_list=[],
                returns=None,
                type_params=[],
            )
        ]:
            pass
        case _:
            raise ValueError("Use only def transform(events): with one return expression.")
    match expr:
        case ast.Call(func=ast.Attribute(value=groups, attr="count"), args=[], keywords=[]):
            total = None
        case ast.Call(
            func=ast.Attribute(value=groups, attr="sum"),
            args=[ast.Constant(value=str() as total)],
            keywords=[],
        ):
            pass
        case _:
            raise ValueError(
                'Finish with .count() or .sum("playback_position_ms") or .sum("event_id").'
            )
    match groups:
        case ast.Call(func=ast.Attribute(value=rows, attr="groupBy"), args=cols, keywords=[]) if (
            all(isinstance(c, ast.Constant) and isinstance(c.value, str) for c in cols)
        ):
            keys = [c.value for c in cols if isinstance(c, ast.Constant)]
        case _:
            raise ValueError('Use .groupBy("country") with literal column names.')
    match rows:
        case ast.Name(id="events"):
            event = None
        case ast.Call(
            func=ast.Attribute(value=ast.Name(id="events"), attr="filter" | "where"),
            args=[
                ast.Compare(
                    left=ast.Attribute(value=ast.Name(id="events"), attr="event_type"),
                    ops=[ast.Eq()],
                    comparators=[ast.Constant(value=str() as event)],
                )
            ],
            keywords=[],
        ):
            pass
        case _:
            raise ValueError('Start with events or events.filter(events.event_type == "play").')
    try:
        return Transform.model_validate({"keys": keys, "event_type": event, "total": total})
    except ValidationError as exc:
        raise ValueError(exc.errors()[0]["msg"]) from exc


def inspect(source: str) -> dict:
    digest = hashlib.sha256(source.encode()).hexdigest()
    try:
        plan = translate(source)
    except ValueError as exc:
        return {"sha256": digest, "transform": None, "issue": str(exc)}
    return {"sha256": digest, "transform": plan.model_dump(), "issue": None}


def get(db: Connection, key: UUID) -> dict:
    row = (
        db.execute(text("SELECT * FROM job_versions WHERE id=:id"), {"id": key})
        .mappings()
        .one_or_none()
    )
    if not row:
        raise LookupError("Unknown job version")
    return dict(row)


def register(db: Connection, request: Registration) -> dict:
    name = request.name.strip()
    info = inspect(request.source)
    db.execute(text("SELECT pg_advisory_xact_lock(47712843, hashtext(:name))"), {"name": name})
    existing = db.scalar(
        text("SELECT id FROM job_versions WHERE name=:name AND sha256=:sha256"),
        {"name": name, "sha256": info["sha256"]},
    )
    if existing:
        return get(db, existing)
    key = uuid4()
    db.execute(
        text("""
        INSERT INTO job_versions(id,name,version,source,sha256,transform,issue)
        SELECT :id,:name,coalesce(max(version),0)+1,:source,:sha256,:transform,:issue
        FROM job_versions WHERE name=:name
    """),
        {
            **info,
            "name": name,
            "id": key,
            "source": request.source,
            "transform": json.dumps(info["transform"]) if info["transform"] else None,
        },
    )
    return get(db, key)


def frozen(db: Connection, key: UUID) -> dict:
    job = get(db, key)
    current = inspect(job["source"])
    if not job["transform"] or any(current[k] != job[k] for k in current):
        raise ValueError("This job version is review-only or its translation changed")
    return {
        "id": str(key),
        "name": job["name"],
        "version": job["version"],
        "sha256": job["sha256"],
        "transform": job["transform"],
    }
