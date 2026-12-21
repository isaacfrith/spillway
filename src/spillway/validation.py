"""Check FZ-001 results outside the Spark measurement window."""

import hashlib
import json
from pathlib import Path

import duckdb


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


def validate(snapshot: Path, output: Path, cap: int = 10_000) -> int:
    """Return verified session count, raising on incomplete or inconsistent data."""
    if cap < 1 or not (output / "_SUCCESS").is_file():
        raise ValueError("Require a positive cap and a complete Spark output")
    manifest = json.loads((snapshot / "manifest.json").read_text())
    paths = verified_files(snapshot, manifest)
    with duckdb.connect(config={"threads": 4, "memory_limit": "4GB"}) as db:
        db.read_parquet(paths).create_view("events")
        db.read_parquet(str(output / "*.parquet")).create_view("actual")
        counts = db.execute("""
            SELECT count(*), count(distinct event_id), count(distinct session_id),
                   count(event_timestamp), count(event_attributes) FROM events
        """).fetchone()
        n = manifest["events"]
        if counts != (n, n, manifest["sessions"], n, n):
            raise ValueError("Input counts, uniqueness or nullability violated")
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
