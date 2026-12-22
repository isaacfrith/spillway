from pathlib import Path

import duckdb
import pytest

from spillway.events import generate
from spillway.jobs import Source, inspect, translate
from spillway.validation import OutputMismatch, validate


@pytest.mark.parametrize(
    "expr",
    [
        "events.groupBy('invalid.column').count()",
        "events.groupBy('country','country').count()",
        "events.groupBy('country').count(1)",
        "events.groupBy('country').sum('country')",
        "events.groupBy(variable).count()",
        "events.filter(events.event_type == 'missing').groupBy('country').count()",
        "events.groupBy('country').count()\n    print(events)",
        "events.select('country')",
    ],
)
def test_review_only(expr: str) -> None:
    result = inspect(f"def transform(events):\n    return {expr}")
    assert result["issue"] and result["transform"] is None


def test_source_limits_and_identity() -> None:
    assert Source(source="x\n").source == "x\n"
    for invalid in [" ", "a\x00b", "ø" * 33000]:
        with pytest.raises(ValueError):
            Source(source=invalid)
    assert inspect("x\n")["sha256"] != inspect("x")["sha256"]


@pytest.mark.parametrize("total", [True, False])
def test_grouped_output(tmp_path: Path, total: bool) -> None:
    snapshot = generate(tmp_path, "tiny", 42)
    expression = 'events.filter(events.event_type == "play").groupBy("country","device_type")'
    expression += '.sum("playback_position_ms")' if total else ".count()"
    plan = translate(f"def transform(events):\n    return {expression}")
    output = tmp_path / "out"
    output.mkdir()
    (output / "_SUCCESS").touch()
    with duckdb.connect() as db:
        db.read_parquet(str(next(snapshot.rglob("*.parquet")))).create_view("events")
        sql = (
            'sum(playback_position_ms)::bigint AS "sum(playback_position_ms)"'
            if total
            else 'count(event_id) AS "count"'
        )
        db.execute(
            f"""COPY (SELECT country,device_type,{sql} FROM events
            WHERE event_type='play' GROUP BY ALL) TO ? (FORMAT PARQUET)""",
            [str(output / "first.parquet")],
        )
        assert validate(snapshot, output, benchmark="transform", transform=plan.model_dump()) == 6
        (output / "copy.parquet").write_bytes((output / "first.parquet").read_bytes())
        with pytest.raises(OutputMismatch):
            validate(snapshot, output, benchmark="transform", transform=plan.model_dump())
