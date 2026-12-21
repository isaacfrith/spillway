import os
from collections.abc import Iterator
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError
from typer.testing import CliRunner

from spillway import api, cli, storage
from spillway.events import generate

pytestmark = pytest.mark.skipif(
    os.getenv("SPILLWAY_INTEGRATION") != "1", reason="requires migrated test database"
)


@pytest.fixture
def db() -> Iterator[Connection]:
    # Connection close rolls back all test records, including simulated worker failures.
    with storage.engine.connect() as conn:
        conn.begin()
        schema = f"test_{uuid4().hex}"
        conn.execute(text(f"CREATE SCHEMA {schema}"))
        conn.execute(text(f"SET LOCAL search_path TO {schema}"))
        config = Config("alembic.ini", attributes={"connection": conn})
        command.upgrade(config, "head")
        api.app.dependency_overrides[api.connection] = lambda: conn
        try:
            yield conn
        finally:
            api.app.dependency_overrides.clear()


def test_api_lineage(db: Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "data/snapshots"
    snapshot = generate(root, "tiny", 42)
    catalogue = api.Catalogue.load()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(api, "source_revision", lambda: "a" * 40)
    monkeypatch.setattr(api.Catalogue, "load", staticmethod(lambda: catalogue))
    client = TestClient(api.app)
    request = {"name": "skew", "snapshot": snapshot.name}
    result = client.post("/experiments", json=request)
    assert result.status_code == 201
    parent = result.json()
    url = f"/runs/{parent['id']}/variants"
    body = {
        "changes": {"session.cap.position": "before_window"},
        "hypothesis": "Bound the final window",
        "prediction": {"reduction_percent": 50},
    }
    assert client.post(url, json={**body, "snapshot": "override"}).status_code == 422
    double = {"session.cap.position": "before_window", "spark.sql.shuffle.partitions": 64}
    assert client.post(url, json={**body, "changes": double}).status_code == 422
    child = client.post(url, json=body).json()
    again = client.post(f"/runs/{child['id']}/repeat").json()
    assert child["id"] != again["id"]
    assert child["specification_id"] == again["specification_id"]
    assert child["snapshot"] == again["snapshot"] == parent["snapshot"]
    assert again["parent_id"] == parent["id"]
    assert again["execution"] == "proposed"
    assert client.get(f"/runs/{again['id']}").json() == again
    assert len(client.get("/runs?limit=2").json()) == 2
    assert client.get("/runs?limit=-1").status_code == 422
    assert (
        db.scalar(
            text("SELECT count(*) FROM runs WHERE experiment_id=:exp"),
            {"exp": UUID(parent["experiment_id"])},
        )
        == 3
    )
    with pytest.raises(DBAPIError, match="immutable"), db.begin_nested():
        db.execute(
            text("UPDATE specifications SET settings='{}' WHERE id=:id"),
            {"id": UUID(child["specification_id"])},
        )


def test_lost_submission_is_never_requeued(db: Connection) -> None:
    run = storage.baseline(db, "lost", {}, "a" * 40, api.Catalogue.load())
    other = storage.repeat(db, run["id"])
    db.execute(
        text("""
            UPDATE runs SET execution='running', metrics='partial',
                application_id=CAST(id AS text),
                lease_until=now() + CASE WHEN id=:lost THEN interval '-1 hour'
                                         ELSE interval '1 hour' END
            WHERE experiment_id=:exp
        """),
        {"lost": run["id"], "exp": run["experiment_id"]},
    )
    assert storage.recover_expired(db) == [run["id"]]
    assert storage.recover_expired(db) == []
    recovered = storage.read_run(db, run["id"])
    assert recovered["execution"] == "reconciliation_required"
    assert recovered["metrics"] == "partial"
    assert recovered["correctness"] == "pending"
    assert recovered["application_id"] == str(run["id"])
    assert storage.read_run(db, other["id"])["execution"] == "running"


def test_cli_uses_shared_api(db: Connection, monkeypatch: pytest.MonkeyPatch) -> None:
    run = storage.baseline(db, "cli", {}, "a" * 40, api.Catalogue.load())
    client = TestClient(api.app)

    def route(method: str, url: str, **options):
        return client.request(method, url, json=options["json"])

    monkeypatch.setattr(cli.httpx, "request", route)
    result = CliRunner().invoke(
        cli.app,
        [
            "variant",
            "new",
            "--from",
            str(run["id"]),
            "--set",
            "spark.sql.shuffle.partitions=64",
            "--hypothesis",
            "Spread work",
            "--spill-reduction",
            "15",
        ],
    )
    assert result.exit_code == 0, result.exception
    assert '"spark.sql.shuffle.partitions": 64' in result.stdout
