from pathlib import Path

import duckdb
import pytest

from spillway import datasets
from spillway.validation import OutputMismatch, validate


def test_versions_and_reference(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    body = b"code,region\n001,east\n002,east\n003,\n"
    first = datasets.save("sales", "csv", body)
    assert datasets.save("sales", "csv", body) == first
    new = datasets.save("sales", "csv", body + b"004,west\n")
    assert new["name"] != first["name"]
    info = datasets.inspect(first["name"])
    assert info["preview"][0][0] == "001"
    assert info["columns"][1]["nulls"] == 1
    assert info["columns"][1]["largest"] == 2
    folder = datasets.ROOT / first["name"]
    out = tmp_path / "output"
    out.mkdir()
    (out / "_SUCCESS").touch()
    with duckdb.connect() as db:
        db.sql(
            """SELECT * FROM (VALUES ('east',2::BIGINT),(NULL,1)) t(region,"count")"""
        ).write_parquet(str(out / "part.parquet"))
    plan = {"keys": ["region"], "event_type": None, "total": None}
    assert validate(folder, out, benchmark="transform", transform=plan) == 2
    (out / "extra.parquet").write_bytes((out / "part.parquet").read_bytes())
    with pytest.raises(OutputMismatch):
        validate(folder, out, benchmark="transform", transform=plan)
    (folder / "input.parquet").write_bytes(b"changed")
    with pytest.raises(ValueError, match="checksum"):
        datasets.inspect(first["name"])


def test_parquet_and_bad_inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    with duckdb.connect() as db:
        db.sql("SELECT 123::BIGINT AS account").write_parquet("input.parquet")
    key = datasets.save("accounts", "parquet", Path("input.parquet").read_bytes())["name"]
    assert datasets.inspect(key)["columns"][0]["type"] == "BIGINT"
    for data in [b"", b"x,x\n1,2", b"bad.name,y\n1,2", b"id,total\n"]:
        with pytest.raises((ValueError, duckdb.Error)):
            datasets.save("bad", "csv", data)
    assert len(datasets.listing()) == 1
    with pytest.raises(ValueError):
        datasets.manifest("../other")
