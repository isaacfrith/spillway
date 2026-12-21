"""Seeded synthetic events for FZ-001."""

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class Profile:
    events: int
    sessions: int
    heavy_sessions: int
    heavy_size: int


PROFILES = {
    "tiny": Profile(10_000, 800, 2, 1_000),
    "small": Profile(1_000_000, 70_000, 5, 40_000),
    "standard": Profile(30_000_000, 2_000_000, 25, 200_000),
}


def generate(root: Path, profile: str, seed: int, width: int = 128) -> Path:
    spec = PROFILES[profile]
    if not 0 <= seed <= 2**31 - 1 or not 0 <= width <= 4096:
        raise ValueError("Seed or payload width outside supported range")
    target = root / f"events-v1-{profile}-{seed}-{width}"
    target.mkdir(parents=True, exist_ok=False)
    partition = target / "event_date=2026-11-30/event_hour=18"
    partition.mkdir(parents=True)
    part = partition / "events.parquet"
    heavy = spec.heavy_sessions * spec.heavy_size
    # Generate in a single ordered stream so the same seed yields stable files.
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute(
            f"""
            COPY (
              WITH ids AS (
                SELECT i AS event_id, hash(i, {seed}) AS h,
                  CASE WHEN i < {heavy} THEN i // {spec.heavy_size}
                    ELSE {spec.heavy_sessions} + (i - {heavy}) %
                    {spec.sessions - spec.heavy_sessions} END AS session_id
                FROM range({spec.events}) AS t(i)
              )
              SELECT event_id, session_id // 2 AS profile_id, session_id,
                TIMESTAMP '2026-11-30 18:00:00' +
                  (h % 3600000)::INTEGER * INTERVAL 1 MILLISECOND AS event_timestamp,
                ['play','pause','seek','heartbeat','stop'][1 + (h % 5)::BIGINT] AS event_type,
                session_id % 10000 AS content_id,
                ['tv','mobile','browser'][1 + session_id % 3] AS device_type,
                CASE WHEN session_id % 10 < 7 THEN 'US' ELSE 'AU' END AS country,
                (h % 3600000)::BIGINT AS playback_position_ms,
                rpad('', {width}, md5(h::VARCHAR)) AS event_attributes
              FROM ids
            ) TO ? (FORMAT PARQUET, COMPRESSION SNAPPY)
            """,
            [str(part)],
        )
    with part.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    manifest = {
        **asdict(spec),
        "generator": 1,
        "duckdb": duckdb.__version__,
        "seed": seed,
        "payload_width": width,
        "window": "2026-11-30T18:00Z/PT1H",
        "files": {str(part.relative_to(target)): checksum},
    }
    (target / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return target
