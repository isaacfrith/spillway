import runpy
from pathlib import Path

import duckdb
import pytest
from typer.testing import CliRunner

from spillway.cli import app
from spillway.domain import WORKLOADS, Benchmark
from spillway.events import generate
from spillway.validation import OutputMismatch, validate


@pytest.mark.parametrize("case", ["join", "files"])
def test_export_contract(tmp_path: Path, case: Benchmark) -> None:
    snapshot = generate(tmp_path, "tiny", 42)
    query = runpy.run_path(WORKLOADS[case].job)["QUERY"]
    with duckdb.connect() as db:
        db.read_parquet(str(next(snapshot.rglob("*.parquet")))).create_view("events")
        db.sql(query).create_view("exported")
        if case == "join":
            assert db.execute("SELECT sum(event_count) FROM exported").fetchone() == (10000,)
            assert db.execute("SELECT count(*) FROM exported WHERE genre IS NULL").fetchone() == (
                1,
            )
            bad = "SELECT * FROM exported WHERE genre IS NOT NULL"
        else:
            bad = "SELECT event_id,session_id,content_id,playback_position_ms+1 AS playback_position_ms FROM exported"
        for label, sql in {
            "correct": "FROM exported",
            "duplicate": "FROM exported UNION ALL FROM exported",
            "wrong": bad,
            "schema": "SELECT *,1 AS extra FROM exported",
        }.items():
            output = tmp_path / label
            output.mkdir()
            (output / "_SUCCESS").touch()
            db.execute(f"COPY ({sql}) TO ? (FORMAT PARQUET)", [str(output / "part.parquet")])
            if label == "correct":
                assert validate(snapshot, output, benchmark=case) == (
                    17 if case == "join" else 2016
                )
                command = ["validate", str(snapshot), str(output), "--benchmark", case]
                result = CliRunner().invoke(app, command)
                assert result.exit_code == 0, (result.output, result.exception)
            else:
                with pytest.raises(OutputMismatch):
                    validate(snapshot, output, benchmark=case)
