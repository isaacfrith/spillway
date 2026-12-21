import os
import shutil
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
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

    def route(method: str, url: str, **options: Any) -> Any:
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


@pytest.fixture
def lab(db: Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[TestClient, dict]:
    for file in ("catalog/knobs.yaml", "benchmarks/sessionize/job.py"):
        destination = tmp_path / file
        destination.parent.mkdir(parents=True)
        shutil.copyfile(file, destination)
    monkeypatch.chdir(tmp_path)
    subprocess.run(["git", "init", "-q"], check=True)
    subprocess.run(["git", "add", "catalog", "benchmarks"], check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "test: fixture",
        ],
        check=True,
    )
    snapshot = generate(Path("data/snapshots"), "tiny", 42)
    monkeypatch.setenv("SPILLWAY_OPERATOR_TOKEN", "x" * 48)
    client = TestClient(api.app)
    parent = client.post("/experiments", json={"name": "skew", "snapshot": snapshot.name})
    assert parent.status_code == 201, parent.text
    return client, parent.json()


OPERATOR = {"Authorization": f"Bearer {'x' * 48}"}


def test_cli_requires_confirmation(
    lab: tuple[TestClient, dict], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, parent = lab
    sent = []

    def route(method: str, url: str, **options: Any) -> Any:
        sent.append((method, options["headers"]))
        return client.request(method, url, json=options["json"], headers=options["headers"])

    monkeypatch.setattr(cli.httpx, "request", route)
    runner = CliRunner()
    command = ["approve", parent["id"]]
    declined = runner.invoke(cli.app, command, input="n\n")
    assert declined.exit_code != 0
    assert sent == [("GET", {})]
    assert not Path(".spillway/worktrees").exists()
    accepted = runner.invoke(cli.app, command, input="y\n")
    assert accepted.exit_code == 0, accepted.exception
    assert sent[-2:] == [("GET", {}), ("POST", OPERATOR)]
    assert "x" * 48 not in accepted.stdout
    saved = client.get(f"/runs/{parent['id']}").json()
    assert saved["approved_specification"]["run"] == parent["id"]
    assert saved["expires_at"] and saved["approval_digest"]


def decision(client: TestClient, run: dict, seconds: int = 600) -> dict:
    expires = int(time.time()) + seconds
    response = client.get(f"/runs/{run['id']}/review?expires_epoch={expires}")
    assert response.status_code == 200
    return {"digest": response.json()["digest"], "expires_epoch": expires}


def test_operator_and_replay_guards(lab: tuple[TestClient, dict], db: Connection) -> None:
    client, parent = lab
    base = f"/runs/{parent['id']}"
    body = decision(client, parent)
    assert client.post(f"{base}/queue").status_code == 409
    url = f"{base}/approve"
    assert client.post(url, json=body).status_code == 403
    wrong = {"Authorization": "Bearer wrong"}
    assert client.post(url, json=body, headers=wrong).status_code == 403
    stale = decision(client, parent, -1)
    assert client.post(url, json=stale, headers=OPERATOR).status_code == 409
    changed = {**body, "expires_epoch": body["expires_epoch"] + 1}
    assert client.post(url, json=changed, headers=OPERATOR).status_code == 409
    assert client.post(url, json=body, headers=OPERATOR).json()["execution"] == "approved"
    assert client.post(url, json=body, headers=OPERATOR).status_code == 409
    assert client.post(f"{base}/queue").json()["execution"] == "queued"
    assert client.post(f"{base}/queue").status_code == 409
    again = client.post(f"{base}/repeat").json()
    other = f"/runs/{again['id']}"
    assert client.post(f"{other}/queue").status_code == 409
    assert client.post(f"{other}/approve", json=body, headers=OPERATOR).status_code == 409
    approved = client.post(f"{other}/approve", json=decision(client, again), headers=OPERATOR)
    assert approved.status_code == 200
    assert len(list(Path(".spillway/worktrees").glob("*/*/.git"))) == 1
    assert db.scalar(text("SELECT count(DISTINCT envelope->>'output') FROM approvals")) == 2


@pytest.mark.parametrize("target", ["job", "manifest", "parquet", "catalogue", "extra"])
def test_queue_rechecks_inputs(lab: tuple[TestClient, dict], target: str) -> None:
    client, parent = lab
    child = client.post(
        f"/runs/{parent['id']}/variants",
        json={
            "changes": {"session.cap.position": "before_window"},
            "hypothesis": "Bound the window",
            "prediction": {"reduction_percent": 50},
        },
    ).json()
    base = f"/runs/{child['id']}"
    result = client.post(f"{base}/approve", json=decision(client, child), headers=OPERATOR)
    assert result.status_code == 200, result.text
    snapshot = Path("data/snapshots") / child["snapshot"]["name"]
    worktree = next(Path(".spillway/worktrees").glob("*/*"))
    files = {
        "job": worktree / "benchmarks/sessionize/job.py",
        "manifest": snapshot / "manifest.json",
        "parquet": next(snapshot.rglob("*.parquet")),
        "catalogue": Path("catalog/knobs.yaml"),
        "extra": snapshot / "unexpected.parquet",
    }
    with files[target].open("ab") as stream:
        stream.write(b"\n")
    assert client.post(f"{base}/queue").status_code == 409
    assert client.get(base).json()["execution"] == "approved"


def test_new_approval_required_after_expiry(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, parent = lab
    base = f"/runs/{parent['id']}"
    body = decision(client, parent)
    monkeypatch.delenv("SPILLWAY_OPERATOR_TOKEN")
    assert client.post(f"{base}/approve", json=body, headers=OPERATOR).status_code == 403
    db.execute(
        text("""
        INSERT INTO approvals(run_id,digest,envelope,approved_by,approved_at,expires_at)
        SELECT id,'expired','{}','test',now()-interval '2 hours',now()-interval '1 hour' FROM runs
    """)
    )
    db.execute(text("UPDATE runs SET execution='approved'"))
    assert client.post(f"{base}/queue").status_code == 409
