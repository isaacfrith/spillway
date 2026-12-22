"""Local content-addressed inputs. Only normalized Parquet reaches Spark."""

import csv
import hashlib
import io
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from pydantic import Field

from spillway.domain import ExperimentInput
from spillway.jobs import Transform
from spillway.validation import verified_files

ROOT = Path("data/snapshots")
LIMIT = 32 * 1024**2
NAME = r"[a-z][a-z0-9-]{0,47}"
IMPORTED = rf"upload-{NAME}-[a-f0-9]{{16}}"
EVENTS = r"events-v1-(tiny|small|standard)-[0-9]+-[0-9]+"
TYPES = {
    "INTEGER",
    "BIGINT",
    "SMALLINT",
    "TINYINT",
    "BOOLEAN",
    "VARCHAR",
    "DATE",
    "DOUBLE",
    "FLOAT",
}


class JobExperiment(ExperimentInput):
    snapshot: str = Field(pattern=rf"^({IMPORTED}|{EVENTS})$")


def manifest(key: str) -> dict:
    if not re.fullmatch(f"{IMPORTED}|{EVENTS}", key):
        raise ValueError("Invalid snapshot name")
    folder = ROOT / key
    if folder.is_symlink():
        raise ValueError("Invalid snapshot path")
    raw = (folder / "manifest.json").read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    data = json.loads(raw)
    if key.startswith("upload-") and key != f"upload-{data['dataset']}-{digest[:16]}":
        raise ValueError("Snapshot manifest changed")
    return {"name": key, "manifest": data, "manifest_sha256": digest}


def describe(key: str) -> dict:
    data = manifest(key)["manifest"]
    return {
        "name": key,
        "dataset": data.get("dataset", key),
        "rows": data.get("rows", data.get("events")),
        "format": data.get("format", "Parquet"),
        "created": data.get("created", ""),
        "bytes": sum(p.stat().st_size for p in (ROOT / key).rglob("*.parquet")),
    }


def listing() -> list[dict]:
    items = []
    for path in ROOT.glob("*/manifest.json"):
        try:
            items.append(describe(path.parent.name))
        except (OSError, ValueError, KeyError):
            items.append(
                {
                    "name": path.parent.name,
                    "dataset": path.parent.name,
                    "issue": "Unavailable",
                    "created": "",
                }
            )
    return sorted(items, key=lambda x: (x["created"], -x.get("rows", 0)), reverse=True)


def connect() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(
        config={
            "threads": 2,
            "memory_limit": "512MB",
            "max_temp_directory_size": "0B",
            "autoinstall_known_extensions": False,
            "autoload_known_extensions": False,
        }
    )


def save(name: str, kind: str, body: bytes) -> dict:
    if not re.fullmatch(NAME, name) or kind not in ("csv", "parquet") or not 0 < len(body) <= LIMIT:
        raise ValueError("Use a dataset slug and a non-empty CSV or Parquet file up to 32 MiB")
    digest = hashlib.sha256(body).hexdigest()
    ROOT.mkdir(parents=True, exist_ok=True)
    for path in ROOT.glob(f"upload-{name}-*/manifest.json"):
        key = path.parent.name
        data = manifest(key)["manifest"]
        if data["dataset"] == name and data["source_sha256"] == digest:
            verified_files(path.parent, data)
            return describe(key)
    with TemporaryDirectory(dir=ROOT.parent) as tmp, connect() as db:
        folder = Path(tmp) / "snapshot"
        folder.mkdir()
        target = folder / "input.parquet"
        source = Path(tmp) / f"source.{kind}"
        source.write_bytes(body)
        if kind == "csv":
            header = next(csv.reader(io.StringIO(body.decode("utf-8-sig"))), [])
            relation = db.read_csv(
                str(source),
                header=True,
                delimiter=",",
                all_varchar=True,
                strict_mode=True,
                compression="none",
            )
            if header != relation.columns:
                raise ValueError("Provide one unique, non-empty CSV header per column")
        else:
            relation = db.read_parquet(str(source))
        columns = dict(zip(relation.columns, map(str, relation.types), strict=True))
        if not 1 <= len(columns) <= 64 or any(
            not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", c) for c in columns
        ):
            raise ValueError("Use 1–64 columns with simple identifiers up to 64 characters")
        if any(
            t not in TYPES and not re.fullmatch(r"DECIMAL\(\d+,\d+\)", t) for t in columns.values()
        ):
            raise ValueError("Use flat text, signed numbers, dates or boolean columns")
        relation.create_view("uploaded")
        count = db.sql("SELECT count(*) FROM uploaded").fetchone()
        if not count or not 1 <= count[0] <= 2_000_000:
            raise ValueError("Use 1 to 2,000,000 rows")
        relation.write_parquet(str(target), compression="snappy")
        with target.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        data = {
            "dataset": name,
            "format": kind.upper() if kind == "csv" else "Parquet",
            "created": datetime.now(UTC).isoformat(),
            "source_sha256": digest,
            "rows": count[0],
            "columns": columns,
            "files": {"input.parquet": checksum},
        }
        raw = json.dumps(data, sort_keys=True).encode()
        (folder / "manifest.json").write_bytes(raw)
        key = f"upload-{name}-{hashlib.sha256(raw).hexdigest()[:16]}"
        folder.rename(ROOT / key)
    return describe(key)


def open_input(db: duckdb.DuckDBPyConnection, snapshot: dict) -> None:
    paths = verified_files(ROOT / snapshot["name"], snapshot["manifest"])
    db.read_parquet(paths, hive_partitioning=False).create_view("events")


def compatible(db: duckdb.DuckDBPyConnection, plan: Transform) -> None:
    source = db.table("events")
    schema = dict(zip(source.columns, map(str, source.types), strict=True))
    for key in plan.keys:
        if key not in schema or key.lower() == "count" or schema[key] in {"FLOAT", "DOUBLE"}:
            raise ValueError(
                f"Choose a grouping column available on this snapshot: {key} is unsupported"
            )
    if plan.event_type and schema.get("event_type") != "VARCHAR":
        raise ValueError("Filtering requires a text event_type column")
    if plan.total and schema.get(plan.total) not in {"BIGINT", "INTEGER", "SMALLINT", "TINYINT"}:
        raise ValueError(f"Sum requires a signed integer column: {plan.total}")


def inspect(key: str) -> dict:
    snapshot = manifest(key)
    with connect() as db:
        open_input(db, snapshot)
        source = db.table("events")
        cols = []
        # Bound profiling cost even on the largest built-in snapshot.
        db.execute("CREATE TEMP TABLE sample AS FROM events LIMIT 10000")
        for column, kind in zip(source.columns, source.types, strict=True):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column):
                raise ValueError("Invalid column")
            stats = db.execute(f'''SELECT count(*) FILTER (WHERE v IS NOT NULL),
                coalesce(sum(n) FILTER (WHERE v IS NULL),0), max(n)
                FROM (SELECT "{column}" AS v,count(*) AS n FROM sample GROUP BY 1)''').fetchone()
            assert stats
            cols.append(
                {
                    "name": column,
                    "type": str(kind),
                    "distinct": stats[0],
                    "nulls": stats[1],
                    "largest": stats[2],
                    "groupable": column.lower() != "count" and str(kind) not in {"DOUBLE", "FLOAT"},
                }
            )
        preview = db.sql("FROM sample LIMIT 10").fetchall()
        return {
            **describe(key),
            "columns": cols,
            "sha256": snapshot["manifest_sha256"],
            "preview": [[None if v is None else str(v)[:120] for v in row] for row in preview],
        }
