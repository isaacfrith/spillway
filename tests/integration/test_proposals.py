import json
import os
import runpy
import shutil
import subprocess
import time
from collections.abc import Iterator
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import duckdb
import pytest
import yaml
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError
from typer.testing import CliRunner

from spillway import api, cli, desktop, logbook, results, scheduler, storage, worker
from spillway.domain import Catalogue
from spillway.events import generate
from spillway.runner import Observation
from spillway.runner import command as driver_command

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
    catalogue = Catalogue.load()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(api, "source_revision", lambda: "a" * 40)
    monkeypatch.setattr(Catalogue, "load", staticmethod(lambda path: catalogue))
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
    run = storage.baseline(db, "lost", {}, "a" * 40, Catalogue.load())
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
    run = storage.baseline(db, "cli", {}, "a" * 40, Catalogue.load())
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
    for file in (
        "catalog/knobs.yaml",
        "catalog/rules.yaml",
        "benchmarks/sessionize/job.py",
        "catalog/join.yaml",
        "catalog/files.yaml",
        "catalog/transform.yaml",
        "benchmarks/transform/job.py",
        "benchmarks/join/job.py",
        "benchmarks/files/job.py",
    ):
        destination = tmp_path / file
        destination.parent.mkdir(parents=True, exist_ok=True)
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


class SimulatedDriver:
    def __init__(self) -> None:
        self.launched: list[UUID] = []
        self.stops: list[UUID] = []
        self.state = "running"
        self.exit_code = 0

    def launch(self, run: dict) -> None:
        self.launched.append(run["id"])
        args = driver_command(run)
        assert args[args.index("--name") + 1] == run["driver_name"]
        assert args[args.index("--output") + 1].endswith(f"/{run['id']}")
        assert any(".spillway/worktrees/" in arg for arg in args)

    def inspect(self, run: dict, *, stop: bool) -> Observation:
        if stop:
            self.stops.append(run["id"])
        if self.state == "unknown":
            raise OSError("Disconnected from Docker")
        return Observation(
            self.state,
            f"app-{run['id']}",
            self.exit_code,
            datetime.now(UTC) if self.state == "exited" else None,
        )


def queued(client: TestClient, run: dict) -> UUID:
    path = f"/runs/{run['id']}"
    assert (
        client.post(f"{path}/approve", json=decision(client, run), headers=OPERATOR).status_code
        == 200
    )
    assert client.post(f"{path}/queue").status_code == 200
    return UUID(run["id"])


def test_dataset_experiment(lab: tuple[TestClient, dict], db: Connection) -> None:
    client, _ = lab
    response = client.post(
        "/datasets?name=sales&kind=csv",
        content=b"region,id\nnorth,01\nnorth,02\nsouth,03\n",
        headers={"content-type": "application/octet-stream"},
    )
    assert response.status_code == 201, response.text
    key = response.json()["name"]
    assert key not in client.get("/board/options").json()["snapshots"]
    body = {"name": "Sales", "snapshot": key}
    assert client.post("/experiments", json=body).status_code == 422
    source = 'def transform(events):\n    return events.groupBy("region").count()'
    preview = client.post(f"/jobs/validate?snapshot={key}", json={"source": source}).json()
    assert preview["preview"]["rows"] == [["north", 2], ["south", 1]]
    assert preview["preview"]["counts"] == {"input": 3, "filtered": 3, "groups": 2}
    job = client.post("/jobs", json={"name": "Counts", "source": source}).json()
    url = f"/jobs/{job['id']}/experiments"
    assert client.post(url, json={**body, "snapshot": "events-v1-tiny-42-128"}).status_code == 409
    created = client.post(url, json=body)
    assert created.status_code == 201, created.text
    baseline = created.json()
    assert client.get(f"/datasets/{key}").json()["usage"][0]["id"] == baseline["id"]
    queued(client, baseline)
    run = scheduler.claim(db, scheduler.Capacity())
    assert run and f"/data/snapshots/{key}/input.parquet" in driver_command(run)


def test_imported_experiment(lab: tuple[TestClient, dict], db: Connection) -> None:
    client, fixture = lab
    source = 'def transform(events):\n    return events.groupBy("country").count()\n'
    body = {"name": "Country groups", "source": source}
    sample = client.post("/jobs/validate", json={"source": source}).json()["preview"]
    assert sample["columns"] == ["country", "count"]
    assert sum(row[1] for row in sample["rows"]) == 10000
    assert client.post("/jobs/validate", json={"source": source}).json()["transform"]["keys"] == [
        "country"
    ]
    assert client.get("/jobs").json() == []
    registered = client.post("/jobs", json=body)
    assert registered.status_code == 201, registered.text
    first = registered.json()
    assert first["version"] == 1
    assert client.post("/jobs", json=body).json()["id"] == first["id"]
    experiment = {"name": "Country test", "snapshot": fixture["snapshot"]["name"]}
    assert (
        client.post("/experiments", json={**experiment, "benchmark": "transform"}).status_code
        == 422
    )
    baseline = client.post(f"/jobs/{first['id']}/experiments", json=experiment).json()
    assert baseline["job_version"] == 1
    later = client.post(
        "/jobs", json={**body, "source": source.replace("country", "device_type")}
    ).json()
    assert later["version"] == 2 and later["sha256"] != first["sha256"]
    unsupported = client.post("/jobs", json={**body, "source": "raise RuntimeError()"}).json()
    assert unsupported["issue"] and unsupported["transform"] is None
    assert client.post(f"/jobs/{unsupported['id']}/experiments", json=experiment).status_code == 409
    assert client.get(f"/jobs/{first['id']}").json()["source"] == source
    assert "source" not in client.get("/jobs").json()[0]
    proposal = {
        "hypothesis": "Smaller partitions",
        "prediction": {"metric": "duration_ms", "reduction_percent": 10},
    }
    url = f"/runs/{baseline['id']}/variants"
    assert (
        client.post(url, json={**proposal, "changes": {"output.partitions": 4}}).status_code == 422
    )
    child = client.post(
        url, json={**proposal, "changes": {"spark.sql.shuffle.partitions": 64}}
    ).json()
    assert child["job_id"] == first["id"]
    key = queued(client, baseline)
    run = scheduler.claim(db, scheduler.Capacity())
    assert run and run["id"] == key
    approved = run["approved_specification"]
    assert approved["imported"]["sha256"] == first["sha256"]
    assert approved["job"] == "benchmarks/transform/job.py"
    command = driver_command(run)
    assert source not in " ".join(command)
    assert json.loads(command[command.index("--transform") + 1]) == first["transform"]
    assert "spark.sql.shuffle.partitions=32" in command
    with pytest.raises(DBAPIError), db.begin_nested():
        db.execute(text("UPDATE job_versions SET source='changed'"))


def test_dashboard_stream(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, parent = lab
    options = client.get("/board/options").json()
    assert options["snapshots"] == [parent["snapshot"]["name"]]
    assert options["workloads"]["files"]["metric"] == "output_files"
    monkeypatch.setattr(storage.engine, "connect", lambda: nullcontext(db))
    monkeypatch.setattr(api.time, "sleep", lambda _: None)
    stream = api.updates()
    first = json.loads(next(stream).removeprefix("data: "))
    assert first["occupied"] == 0
    assert first["runs"][0]["id"] == parent["id"]
    assert first["runs"][0]["snapshot_name"] == parent["snapshot"]["name"]
    assert first["runs"][0]["duration_ms"] is None
    assert next(stream).startswith(": heartbeat")
    queued(client, parent)
    assert scheduler.claim(db, scheduler.Capacity())
    active = json.loads(next(stream).removeprefix("data: "))
    assert active["occupied"] == 1
    assert active["runs"][0]["execution"] == "submitting"
    assert "approved_specification" not in active["runs"][0]


@pytest.mark.parametrize("pair", [True, False])
def test_desktop_decision(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch, pair: bool
) -> None:
    client, parent = lab
    selected = parent
    if pair:
        selected = client.post(
            f"/runs/{parent['id']}/variants",
            json={
                "changes": {"spark.sql.shuffle.partitions": 64},
                "hypothesis": "Reduce sort pressure",
                "prediction": {"reduction_percent": 25},
            },
        ).json()
    path = f"/board/{selected['id']}"
    headers = {"host": "127.0.0.1:8766", "origin": "http://127.0.0.1:8766"}
    monkeypatch.setattr(desktop, "enabled", lambda: False)
    assert client.get(path + "/review", headers=headers).status_code == 403
    monkeypatch.setattr(desktop, "enabled", lambda: True)
    preview = client.get(path + "/review", headers=headers).json()
    choice = {"digest": preview["digest"], "expires_epoch": preview["envelope"]["expires_epoch"]}

    def decline(message: str) -> None:
        raise ValueError("Declined")

    monkeypatch.setattr(desktop, "confirm", decline)
    assert client.post(path + "/start", json=choice, headers=headers).status_code == 409
    assert db.scalar(text("SELECT count(*) FROM approvals")) == 0
    assert db.scalar(text("SELECT count(*) FROM plans")) == 0
    prompts = []
    monkeypatch.setattr(desktop, "confirm", prompts.append)
    assert (
        client.post(
            path + "/start", json=choice, headers={**headers, "origin": "https://example.org"}
        ).status_code
        == 403
    )
    assert (
        client.post(
            path + "/start", json={**choice, "digest": "0" * 64}, headers=headers
        ).status_code
        == 409
    )
    assert not prompts
    response = client.post(path + "/start", json=choice, headers=headers)
    assert response.status_code == 200, response.text
    assert response.json()["queued"] == ([parent["id"], selected["id"]] if pair else [parent["id"]])
    assert choice["digest"] in prompts[0]
    assert client.post(path + "/start", json=choice, headers=headers).status_code == 409
    assert len(prompts) == 1
    capacity = scheduler.Capacity(slots=2, cores=4, driver_mib=2048)
    run = scheduler.claim(db, capacity)
    assert run and str(run["id"]) == parent["id"]
    assert not scheduler.claim(db, capacity)
    assert client.post(path + "/stop", headers=headers).status_code == 200
    assert storage.read_run(db, run["id"])["execution"] == "cancellation_requested"
    if pair:
        assert storage.read_run(db, UUID(selected["id"]))["execution"] == "cancelled"


def test_two_slot_round(lab: tuple[TestClient, dict], db: Connection) -> None:
    client, parent = lab
    ids = set()
    for partitions in (4, 8, 16, 64, 128):
        variant = client.post(
            f"/runs/{parent['id']}/variants",
            json={
                "changes": {"spark.sql.shuffle.partitions": partitions},
                "hypothesis": "Change shuffle distribution",
                "prediction": {"reduction_percent": 10},
            },
        ).json()
        ids.add(queued(client, variant))
    capacity = scheduler.Capacity(slots=2, cores=4, driver_mib=2048)
    runner = SimulatedDriver()
    for size in (2, 2, 1):
        runner.state = "running"
        while run := scheduler.claim(db, capacity):
            worker.reconcile(db, run["id"], runner, initial=True)
        active = scheduler.active_ids(db)
        assert len(active) == size
        runner.state = "exited"
        for key in active:
            worker.reconcile(db, key, runner)
            assert storage.read_run(db, key)["execution"] == "succeeded"
    assert set(runner.launched) == ids and len(runner.launched) == 5


def test_cancel_and_recover_lost_driver(lab: tuple[TestClient, dict], db: Connection) -> None:
    client, parent = lab
    key = queued(client, parent)
    for limits in ({"cores": 1}, {"driver_mib": 512}, {"executor_mib": 256}):
        assert scheduler.claim(db, scheduler.Capacity(**limits)) is None
    assert scheduler.claim(db, scheduler.Capacity())
    runner = SimulatedDriver()
    runner.state = "unknown"
    worker.reconcile(db, key, runner, initial=True)
    assert storage.read_run(db, key)["execution"] == "reconciliation_required"
    again = client.post(f"/runs/{key}/repeat").json()
    queued(client, again)
    assert scheduler.claim(db, scheduler.Capacity()) is None
    runner.state = "running"
    worker.reconcile(db, key, runner)
    assert storage.read_run(db, key)["execution"] == "running"
    url = f"/runs/{key}/cancel"
    body = {"reason": "Operator requested stop"}
    assert client.post(url, json=body).status_code == 403
    assert client.post(url, json=body, headers=OPERATOR).status_code == 200
    runner.state = "draining"
    worker.reconcile(db, key, runner)
    assert runner.stops == [key]
    assert scheduler.claim(db, scheduler.Capacity()) is None
    runner.state = "exited"
    worker.reconcile(db, key, runner)
    assert storage.read_run(db, key)["execution"] == "cancelled"
    assert runner.launched == [key]
    assert scheduler.claim(db, scheduler.Capacity())


def test_resume_past_deadline(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = queued(*lab)
    run = scheduler.claim(db, scheduler.Capacity())
    assert run
    runner = SimulatedDriver()
    worker.reconcile(db, key, runner, initial=True)
    monkeypatch.setattr(worker.time, "time", lambda: run["deadline"].timestamp() + 3600)
    worker.reconcile(db, key, runner)
    assert runner.stops == [key]
    assert storage.read_run(db, key)["execution"] == "cancellation_requested"


def test_tampering_after_queue_blocks_dispatch(
    lab: tuple[TestClient, dict], db: Connection
) -> None:
    key = queued(*lab)
    job = next(Path(".spillway/worktrees").glob("*/*/benchmarks/sessionize/job.py"))
    with job.open("a") as stream:
        stream.write("\n# unapproved change\n")
    assert scheduler.claim(db, scheduler.Capacity()) is None
    assert storage.read_run(db, key)["execution"] == "rejected"


def test_worker_tick_checks_cluster_and_retains_failure(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = queued(*lab)
    runner = SimulatedDriver()
    limits = scheduler.Capacity()
    spark_worker = {"state": "ALIVE", "coresfree": 1, "memoryfree": 2048}
    cluster = {"status": "ALIVE", "cores": 2, "memory": 2048, "workers": [spark_worker]}
    monkeypatch.setattr(worker, "master", lambda: cluster)
    monkeypatch.setattr(storage.engine, "begin", lambda: nullcontext(db))
    worker.tick(runner, limits)
    assert not runner.launched
    spark_worker["coresfree"] = 2
    worker.tick(runner, limits)
    assert runner.launched == [key]
    db.execute(
        text("UPDATE runs SET lease_until=now()-interval '2 minutes' WHERE id=:key"), {"key": key}
    )
    runner.state = "exited"
    runner.exit_code = 1
    worker.tick(runner, limits)
    worker.tick(runner, limits)
    result = storage.read_run(db, key)
    assert result["execution"] == "failed"
    assert result["correctness"] == "unavailable"
    assert result["application_id"] == f"app-{key}"
    assert result["finished_at"]
    assert runner.launched == [key]


def test_results_and_offline_notebook(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, parent = lab
    for key, value in [
        ("user.name", "Fixture"),
        ("user.email", "test@example.org"),
        ("commit.gpgsign", "false"),
    ]:
        subprocess.run(["git", "config", key, value], check=True)
    logbook.LOG.write_text("# Manual calibration\n")
    subprocess.run(["git", "add", "EXPERIMENTS.md"], check=True)
    subprocess.run(["git", "commit", "-qm", "test: seed notebook"], check=True)
    ids = []
    monkeypatch.setattr(results, "check_output", lambda run: ("passed", 1))
    for i, spill in enumerate([1000, 400, 100]):
        if i:
            parent = client.post(
                f"/runs/{parent['id']}/variants",
                json={
                    "changes": {"spark.sql.shuffle.partitions": 32 * (i + 1)},
                    "hypothesis": "Spread the shuffle",
                    "prediction": {"reduction_percent": 50},
                },
            ).json()
        key = queued(client, parent)
        ids.append(str(key))
        assert scheduler.claim(db, scheduler.Capacity())
        driver = SimulatedDriver()
        driver.state = "exited"
        worker.reconcile(db, key, driver, initial=True)
        raw = {
            "application": {
                "name": f"spillway-{key}",
                "attempts": [{"duration": 5000, "appSparkVersion": "3.5.5"}],
            },
            "stages": [
                {
                    "stageId": 1,
                    "attemptId": 0,
                    "status": "COMPLETE",
                    "diskBytesSpilled": spill,
                    "memoryBytesSpilled": 0,
                    "numFailedTasks": 0,
                    "shuffleReadBytes": 10,
                    "shuffleWriteBytes": 20,
                }
            ],
            "sql": [],
        }
        monkeypatch.setattr(results.metrics, "capture", lambda app, data=raw: data)
        assert results.next_result(db) == key
    assert results.next_result(db) is None
    monkeypatch.setattr(results.metrics, "capture", lambda _: pytest.fail("History requested"))
    comparison = client.get(f"/runs/{ids[2]}/compare").json()
    assert comparison["parent"]["metrics"]["disk_spill_bytes"]["percent"] == -75
    assert comparison["original_baseline"]["metrics"]["disk_spill_bytes"]["percent"] == -90
    assert comparison["verdict"] == "supported"
    assert client.post("/log/rebuild").status_code == 403
    assert client.post("/log/rebuild", headers=OPERATOR).json() == {"changed": True}
    assert not logbook.rebuild(db)
    assert logbook.LOG.read_text().startswith("# Manual calibration\n")
    assert logbook.LOG.read_text().count("supported") == 2
    assert not subprocess.check_output(["git", "status", "--porcelain", "--", "EXPERIMENTS.md"])


def test_agent_only_proposes_a_matched_rule(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, parent = lab
    key = queued(client, parent)
    assert scheduler.claim(db, scheduler.Capacity())
    runner = SimulatedDriver()
    runner.state = "exited"
    worker.reconcile(db, key, runner, initial=True)
    raw = {
        "application": {"name": f"spillway-{key}", "attempts": [{"duration": 1000}]},
        "stages": [
            {
                "stageId": 0,
                "attemptId": 0,
                "status": "COMPLETE",
                "diskBytesSpilled": 1234,
                "numFailedTasks": 0,
                "memoryBytesSpilled": 9900,
                "shuffleReadBytes": 0,
                "shuffleWriteBytes": 0,
                "taskMetricsDistributions": {"quantiles": [0.5, 0.99], "duration": [10, 151]},
            }
        ],
        "sql": [],
    }
    monkeypatch.setattr(results.metrics, "capture", lambda app: raw)
    monkeypatch.setattr(results, "check_output", lambda run: ("passed", 1))
    assert results.next_result(db) == key
    diagnosis = client.get(f"/runs/{key}/diagnosis")
    assert diagnosis.json()["findings"][0]["rule_id"] == "severe_task_skew"
    endpoint = f"/runs/{key}/suggestions"
    suggestion = {
        "rule_id": "severe_task_skew",
        "hypothesis": "Bound oversized sessions",
        "prediction": {"reduction_percent": 50},
    }
    for override in (
        {"rule_id": "distributed_spill"},
        {"rule_id": "arbitrary"},
        {"changes": {"spark.sql.shuffle.partitions": 100}},
        {"prediction": {}},
    ):
        assert client.post(endpoint, json=suggestion | override).status_code == 422
    result = client.post(endpoint, json=suggestion)
    assert result.status_code == 201, result.text
    child = result.json()
    assert child["settings"]["session.cap.position"] == "before_window"
    assert child["execution"] == "proposed"
    assert client.post(f"/runs/{child['id']}/queue").status_code == 409


def validation_plan(client: TestClient, snapshot: str) -> dict:
    config = Path(__file__).resolve().parents[2] / "configs/validation.yaml"
    body = yaml.safe_load(config.read_text())
    body["snapshot"] = snapshot
    response = client.post("/plans", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def test_validation_round(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, baseline = lab
    plan = validation_plan(client, baseline["snapshot"]["name"])
    assert len(plan["runs"]) == 6
    first = plan["runs"][0]
    single = client.post(
        f"/runs/{first['id']}/approve", json=decision(client, first), headers=OPERATOR
    )
    assert single.status_code == 409
    path = f"/plans/{plan['id']}"
    until = int(time.time()) + 600
    preview = client.get(f"{path}/review?expires_epoch={until}").json()
    body = {"expires_epoch": until, "digest": preview["digest"]}
    assert client.post(f"{path}/start", json=body).status_code == 403
    changed = {**body, "expires_epoch": until + 1}
    assert client.post(f"{path}/start", json=changed, headers=OPERATOR).status_code == 409
    assert db.scalar(text("SELECT count(*) FROM approvals")) == 0

    def route(method: str, url: str, **options: Any) -> Any:
        return client.request(method, url, json=options["json"], headers=options["headers"])

    monkeypatch.setattr(cli.httpx, "request", route)
    command = ["plan", "start", plan["id"]]
    assert CliRunner().invoke(cli.app, command, input="n\n").exit_code != 0
    assert db.scalar(text("SELECT count(*) FROM approvals")) == 0
    accepted = CliRunner().invoke(cli.app, command, input="y\n")
    assert accepted.exit_code == 0, accepted.exception
    assert "exactly 6 runs" in accepted.stdout
    assert client.post(f"{path}/start", json=body, headers=OPERATOR).status_code == 409
    assert db.scalar(text("SELECT count(*) FROM approvals")) == 6

    def snapshot(app_id: str) -> dict:
        return {
            "application": {
                "name": app_id.replace("app-", "spillway-"),
                "attempts": [{"duration": 900, "appSparkVersion": "3.5.5"}],
            },
            "stages": [
                {
                    "stageId": 0,
                    "attemptId": 0,
                    "status": "COMPLETE",
                    "diskBytesSpilled": 1000,
                    "numFailedTasks": 0,
                    "memoryBytesSpilled": 0,
                    "shuffleReadBytes": 0,
                    "shuffleWriteBytes": 0,
                }
            ],
            "sql": [],
        }

    monkeypatch.setattr(results.metrics, "capture", snapshot)
    monkeypatch.setattr(results, "check_output", lambda run: ("passed", 1))
    driver = SimulatedDriver()
    # A larger worker budget must still respect the approved two-slot limit.
    capacity = scheduler.Capacity(slots=3, cores=6, driver_mib=3072)
    for count in (1, 2, 2, 1):
        driver.state = "running"
        while run := scheduler.claim(db, capacity):
            worker.reconcile(db, run["id"], driver, initial=True)
        active = scheduler.active_ids(db)
        assert len(active) == count
        driver.state = "exited"
        for key in active:
            worker.reconcile(db, key, driver)
        assert scheduler.claim(db, capacity) is None
        for _ in active:
            assert results.next_result(db) in active
    assert [str(key) for key in driver.launched] == [r["id"] for r in plan["runs"]]
    final = client.get(path).json()
    assert final["progress"] == {
        "total": 6,
        "dispatched": 6,
        "peak_reservations": 2,
        "validated": 6,
        "failed": 0,
        "cancelled": 0,
    }
    assert final["runs"][0]["measurements"]["disk_spill_bytes"] == 1000
    assert all(r["correctness"] == "passed" and r["metrics"] == "complete" for r in final["runs"])
    comparison = CliRunner().invoke(cli.app, ["compare", plan["runs"][1]["id"], "--json"])
    assert comparison.exit_code == 0, comparison.exception
    assert json.loads(comparison.stdout)["parent"]["reference_id"] == first["id"]
    assert logbook.render(db).count("succeeded") == 6


@pytest.mark.parametrize("failed_baseline", [True, False])
def test_plan_stops_admission(
    lab: tuple[TestClient, dict], db: Connection, failed_baseline: bool
) -> None:
    client, baseline = lab
    plan = validation_plan(client, baseline["snapshot"]["name"])
    path = f"/plans/{plan['id']}"
    until = int(time.time()) + 600
    preview = client.get(f"{path}/review?expires_epoch={until}").json()
    body = {"expires_epoch": until, "digest": preview["digest"]}
    assert client.post(f"{path}/start", json=body, headers=OPERATOR).status_code == 200
    db.execute(
        text("""
        UPDATE runs SET execution='succeeded', correctness=:status, metrics='complete',
        finished_at=clock_timestamp() WHERE id=:id
    """),
        {"status": "failed" if failed_baseline else "passed", "id": UUID(plan["runs"][0]["id"])},
    )
    if not failed_baseline:
        for _ in range(2):
            run = scheduler.claim(db, scheduler.Capacity())
            assert run
            driver = SimulatedDriver()
            driver.state = "exited"
            driver.exit_code = 1
            worker.reconcile(db, run["id"], driver, initial=True)
    assert scheduler.claim(db, scheduler.Capacity()) is None
    final = client.get(path).json()
    assert final["runs"][-1]["execution"] == "cancelled"
    assert not any(row["execution"] == "queued" for row in final["runs"])


def test_cancel_running_plan(lab: tuple[TestClient, dict], db: Connection) -> None:
    client, baseline = lab
    plan = validation_plan(client, baseline["snapshot"]["name"])
    path = f"/plans/{plan['id']}"
    until = int(time.time()) + 600
    preview = client.get(f"{path}/review?expires_epoch={until}").json()
    body = {"expires_epoch": until, "digest": preview["digest"]}
    assert client.post(f"{path}/start", json=body, headers=OPERATOR).status_code == 200
    run = scheduler.claim(db, scheduler.Capacity())
    assert run
    driver = SimulatedDriver()
    worker.reconcile(db, run["id"], driver, initial=True)
    reason = {"reason": "Stop the validation round"}
    assert client.post(f"{path}/cancel", json=reason).status_code == 403
    for _ in range(2):
        result = client.post(f"{path}/cancel", json=reason, headers=OPERATOR).json()
        assert result["progress"]["cancelled"] == 5
        assert result["runs"][0]["execution"] == "cancellation_requested"
        assert scheduler.active_ids(db) == [run["id"]]
    driver.state = "exited"
    worker.reconcile(db, run["id"], driver)
    assert client.get(path).json()["progress"]["cancelled"] == 6
    assert scheduler.claim(db, scheduler.Capacity()) is None


@pytest.mark.parametrize("case", ["join", "files"])
def test_benchmark_round(
    lab: tuple[TestClient, dict], db: Connection, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    client, fixture = lab
    config = Path(__file__).resolve().parents[2] / f"configs/{case}.yaml"
    body = yaml.safe_load(config.read_text())
    body["snapshot"] = fixture["snapshot"]["name"]
    plan = client.post("/plans", json=body).json()
    assert plan["benchmark"] == case
    root = f"/runs/{plan['runs'][0]['id']}"
    variant = body["variants"][0]
    for invalid in (
        {"changes": {"session.cap.position": "before_window"}},
        {"prediction": {"metric": "disk_spill_bytes", "reduction_percent": 10}},
    ):
        assert client.post(f"{root}/variants", json=variant | invalid).status_code == 422
    assert client.get(f"{root}/diagnosis").json()["eligible"] is False
    path = f"/plans/{plan['id']}"
    until = int(time.time()) + 600
    preview = client.get(f"{path}/review?expires_epoch={until}").json()
    decision_body = {"expires_epoch": until, "digest": preview["digest"]}
    assert client.post(f"{path}/start", json=decision_body, headers=OPERATOR).status_code == 200
    driver = SimulatedDriver()
    driver.state = "exited"
    for i, member in enumerate(plan["runs"]):
        run = scheduler.claim(db, scheduler.Capacity())
        assert run and str(run["id"]) == member["id"]
        spec = run["approved_specification"]
        assert spec["job"] == f"benchmarks/{case}/job.py"
        args = driver_command(run)
        assert "--position" not in args
        if case == "join":
            assert "spark.sql.autoBroadcastJoinThreshold=-1" in args
            assert f"spark.sql.adaptive.autoBroadcastJoinThreshold={[-1, 10485760][i]}" in args
        else:
            assert args[-2:] == ["--partitions", ["256", "8"][i]]
        worker.reconcile(db, run["id"], driver, initial=True)
        raw = {
            "application": {
                "name": run["driver_name"],
                "attempts": [{"duration": 1000 - i * 200, "appSparkVersion": "3.5.5"}],
            },
            "stages": [
                {
                    "stageId": 0,
                    "attemptId": 0,
                    "status": "COMPLETE",
                    "diskBytesSpilled": 0,
                    "numFailedTasks": 0,
                    "memoryBytesSpilled": 0,
                    "shuffleReadBytes": 10,
                    "shuffleWriteBytes": 10,
                }
            ],
            "sql": [],
        }

        def copy_output(
            command: list[str], job: str = spec["job"], index: int = i, **kwargs: Any
        ) -> None:
            assert command[:2] == ["docker", "cp"]
            output = Path(command[-1])
            output.mkdir()
            (output / "_SUCCESS").touch()
            query = runpy.run_path(job)["QUERY"]
            with duckdb.connect() as conn:
                conn.read_parquet(str(next(Path("data").rglob("*.parquet")))).create_view("events")
                conn.sql(query).create_view("exported")
                parts = 10 if case == "files" and index == 0 else 1
                for part in range(parts):
                    sql = "FROM exported"
                    if parts > 1:
                        sql += f" WHERE event_id % {parts} = {part}"
                    conn.execute(
                        f"COPY ({sql}) TO ? (FORMAT PARQUET)", [str(output / f"{part}.parquet")]
                    )

        with monkeypatch.context() as patch:
            patch.setattr(results.metrics, "capture", lambda app, data=raw: data)
            patch.setattr(results.subprocess, "run", copy_output)
            assert results.next_result(db) == run["id"]
    comparison = client.get(f"/runs/{plan['runs'][1]['id']}/compare").json()
    assert comparison["verdict"] == "supported"
    metric = variant["prediction"]["metric"]
    assert comparison["parent"]["metrics"][metric]["percent"] == (-20 if case == "join" else -90)
    assert metric in logbook.render(db)
    assert client.get(path).json()["progress"]["validated"] == 2
