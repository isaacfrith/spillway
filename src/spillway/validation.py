"""Check benchmark results outside the Spark measurement window."""

import hashlib
import json
from pathlib import Path

import duckdb

from spillway.domain import Benchmark
from spillway.jobs import Transform


class OutputMismatch(ValueError):
    """Completed output differs from the reference calculation."""


def verified_files(snapshot: Path, manifest: dict) -> list[str]:
    """Check the exact file set as well as individual digests before using a snapshot."""
    names = {p.relative_to(snapshot).as_posix() for p in snapshot.rglob("*.parquet")}
    if not names or names != set(manifest["files"]):
        raise ValueError("Snapshot file set changed")
    paths: list[str] = []
    for name, expected in manifest["files"].items():
        path = (snapshot / name).resolve()
        if not path.is_relative_to(snapshot.resolve()):
            raise ValueError("File outside snapshot")
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError(f"Snapshot checksum mismatch: {name}")
        paths.append(str(path))
    return paths


def validate_export(db: duckdb.DuckDBPyConnection, benchmark: Benchmark) -> int:
    if benchmark == "join":
        # Derive the lookup arithmetically, without building or joining a dimension.
        expected = """
            SELECT CASE WHEN content_id BETWEEN 0 AND 9999 AND content_id % 7 != 0
                        THEN content_id % 16 END AS genre,
                   count(*) AS event_count, sum(event_id) AS event_id_sum,
                   sum(playback_position_ms) AS playback_ms
            FROM events GROUP BY 1
        """
    elif benchmark == "files":
        # Input event IDs are unique. Account for both retained and excluded events.
        expected = "SELECT event_id, session_id, content_id, playback_position_ms FROM events"
    else:
        raise ValueError("Unknown export contract")
    reference = db.sql(expected)
    actual = db.table("actual")
    if reference.columns != actual.columns or any(str(t) != "BIGINT" for t in actual.types):
        raise OutputMismatch("Unexpected export schema")
    if benchmark == "files":
        counts = db.execute("""
            SELECT count(a.event_id), count(DISTINCT a.event_id), count(*) FILTER (
                WHERE e.event_id IS NULL
                   OR (e.event_type = 'play') IS DISTINCT FROM (a.event_id IS NOT NULL)
                   OR (a.event_id IS NOT NULL AND (
                       a.session_id IS DISTINCT FROM e.session_id
                       OR a.content_id IS DISTINCT FROM e.content_id
                       OR a.playback_position_ms IS DISTINCT FROM e.playback_position_ms))
            )
            FROM events e FULL OUTER JOIN actual a ON a.event_id = e.event_id
        """).fetchone()
        if not counts or counts[0] != counts[1] or counts[2]:
            raise OutputMismatch("Incorrect play event export")
        return counts[0]
    reference.create_view("expected")
    counts = db.execute("""
        SELECT (SELECT count(*) FROM expected),
               EXISTS (FROM expected EXCEPT ALL FROM actual),
               EXISTS (FROM actual EXCEPT ALL FROM expected)
    """).fetchone()
    if not counts or counts[1] or counts[2]:
        raise OutputMismatch(f"Incorrect {benchmark} output")
    return counts[0]


def reference_groups(db: duckdb.DuckDBPyConnection, plan: Transform) -> None:
    # Column names come exclusively from the closed Transform model.
    keys = ", ".join(f'"{key}"' for key in plan.keys)
    aggregate = f"sum({plan.total})" if plan.total else "count(*)"
    name = f"sum({plan.total})" if plan.total else "count"
    where = "WHERE event_type = ?" if plan.event_type else ""
    db.execute(
        f"""
        CREATE TEMP TABLE expected AS SELECT {keys}, CAST({aggregate} AS BIGINT) AS "{name}"
        FROM events {where} GROUP BY {keys}
    """,
        [plan.event_type] if plan.event_type else [],
    )


def validate_transform(db: duckdb.DuckDBPyConnection, plan: Transform) -> int:
    reference_groups(db, plan)
    expected, actual = db.table("expected"), db.table("actual")
    if expected.columns != actual.columns or expected.types != actual.types:
        raise OutputMismatch("Imported job result schema differs from the approved contract")
    counts = db.execute("""
        SELECT (SELECT count(*) FROM expected),
               EXISTS (FROM expected EXCEPT ALL FROM actual),
               EXISTS (FROM actual EXCEPT ALL FROM expected)
    """).fetchone()
    if not counts or counts[1] or counts[2]:
        raise OutputMismatch("Incorrect grouped output")
    return counts[0]


def validate(
    snapshot: Path,
    output: Path,
    cap: int = 10_000,
    *,
    benchmark: Benchmark = "sessionize",
    transform: dict | None = None,
) -> int:
    """Return the verified row count, raising on incomplete or inconsistent data."""
    if cap < 1 or not (output / "_SUCCESS").is_file():
        raise ValueError("Require a positive cap and a complete Spark output")
    manifest = json.loads((snapshot / "manifest.json").read_text())
    paths = verified_files(snapshot, manifest)
    with duckdb.connect(config={"threads": 4, "memory_limit": "4GB"}) as db:
        db.read_parquet(paths).create_view("events")
        parts = sorted(output.rglob("*.parquet"))
        if not parts or any(p.parent != output or not p.is_file() for p in parts):
            raise OutputMismatch("Expected flat Parquet output")
        db.read_parquet(
            [str(p) for p in parts], union_by_name=True, hive_partitioning=False
        ).create_view("actual")
        if "dataset" in manifest:
            if benchmark != "transform" or db.execute("SELECT count(*) FROM events").fetchone() != (
                manifest["rows"],
            ):
                raise ValueError("Wrong workload or row count for imported dataset")
            return validate_transform(db, Transform.model_validate(transform))
        counts = db.execute("""
            SELECT count(*), count(distinct event_id), count(distinct session_id),
                   count(event_timestamp), count(event_attributes) FROM events
        """).fetchone()
        n = manifest["events"]
        if counts != (n, n, manifest["sessions"], n, n):
            raise ValueError("Input counts, uniqueness or nullability violated")
        if benchmark == "transform":
            return validate_transform(db, Transform.model_validate(transform))
        if benchmark != "sessionize":
            return validate_export(db, benchmark)
        # Recompute from the original input. EXCEPT ALL also catches duplicate output rows.
        result = db.execute(
            """
            WITH ordered AS (
                SELECT session_id, event_id, length(event_attributes) AS chars,
                       epoch_ms(event_timestamp) AS ms
                FROM events
                QUALIFY row_number() OVER (
                    PARTITION BY session_id ORDER BY event_timestamp, event_id
                ) <= ?
            ), gaps AS (
                SELECT *, ms - lag(ms) OVER (
                    PARTITION BY session_id ORDER BY ms, event_id
                ) AS gap FROM ordered
            ), expected AS (
                SELECT session_id, count(*), max(gap), sum(event_id), sum(chars)
                FROM gaps GROUP BY session_id
            ), observed AS (
                SELECT session_id, retained, max_gap_ms, event_id_sum, payload_chars FROM actual
            )
            SELECT count(*) FROM (
                (FROM expected EXCEPT ALL FROM observed)
                UNION ALL
                (FROM observed EXCEPT ALL FROM expected)
            )
            """,
            [cap],
        ).fetchone()
        if result != (0,):
            raise OutputMismatch(f"Session result differences: {result}")
    return manifest["sessions"]
