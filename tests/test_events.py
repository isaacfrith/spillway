import json
from pathlib import Path

import duckdb
import pytest
from typer.testing import CliRunner

from spillway.cli import app
from spillway.events import generate


def test_snapshot(tmp_path: Path) -> None:
    first = generate(tmp_path, "tiny", 42)
    repeat = generate(tmp_path / "repeat", "tiny", 42)
    manifest = (first / "manifest.json").read_bytes()
    assert manifest == (repeat / "manifest.json").read_bytes()
    file = next(iter(json.loads(manifest)["files"]))
    with duckdb.connect() as db:
        row = db.execute(
            """SELECT count(*), count(distinct event_id), count(distinct session_id),
            count(*) filter (where session_id < 2), min(length(event_attributes))
            FROM read_parquet(?)""",
            [str(first / file)],
        ).fetchone()
    assert row == (10000, 10000, 800, 2000, 128)
    with pytest.raises(FileExistsError):
        generate(tmp_path, "tiny", 42)


def test_unknown_profile() -> None:
    result = CliRunner().invoke(app, ["data", "generate", "--profile", "missing"])
    assert result.exit_code == 2
