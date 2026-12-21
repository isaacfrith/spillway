from pathlib import Path

import duckdb
import pytest

from spillway.events import generate
from spillway.reference import Event, reference
from spillway.validation import validate


def test_validation_checks_multiplicity_and_snapshot(tmp_path: Path) -> None:
    snapshot = generate(tmp_path, "tiny", 42)
    output = tmp_path / "results"
    output.mkdir()
    with pytest.raises(ValueError, match="complete"):
        validate(snapshot, output)
    (output / "_SUCCESS").touch()
    part = next(snapshot.rglob("*.parquet"))
    with duckdb.connect() as db:
        rows = db.execute(
            """SELECT session_id, epoch_ms(event_timestamp), event_id, event_attributes
            FROM read_parquet(?)""",
            [str(part)],
        ).fetchall()
        expected = reference((Event(*row) for row in rows), 3)
        db.execute("""CREATE TABLE results(session_id BIGINT, retained BIGINT, max_gap_ms BIGINT,
                    event_id_sum BIGINT, payload_chars BIGINT)""")
        db.executemany(
            "INSERT INTO results VALUES (?,?,?,?,?)", [(k, *v) for k, v in expected.items()]
        )
        db.execute("COPY results TO ? (FORMAT PARQUET)", [str(output / "valid.parquet")])
        assert validate(snapshot, output, 3) == 800
        db.execute("COPY results TO ? (FORMAT PARQUET)", [str(output / "duplicate.parquet")])
        with pytest.raises(ValueError, match="differences"):
            validate(snapshot, output, 3)
    with part.open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(ValueError, match="checksum"):
        validate(snapshot, output, 3)
