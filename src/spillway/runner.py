"""One named, retained driver container per run in the local Compose project."""

import json
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen

from spillway.worktrees import checkout

# Runs as container PID 1. Check both clocks even if the host worker goes away.
DRIVER = """
import os, signal, subprocess, sys, time
end = float(sys.argv[1])
timer = time.monotonic() + min(end - time.time(), float(sys.argv[2]))
def remaining():
    return min(end - time.time(), timer - time.monotonic())
if remaining() <= 5:
    sys.exit(124)
child = subprocess.Popen(sys.argv[3:], start_new_session=True)
def terminate(*args):
    os.killpg(child.pid, signal.SIGTERM)
    try:
        child.wait(timeout=4)
    except subprocess.TimeoutExpired:
        os.killpg(child.pid, signal.SIGKILL)
    sys.exit(124 if not args else 143)
signal.signal(signal.SIGTERM, terminate)
while child.poll() is None:
    if remaining() <= 5:
        terminate()
    time.sleep(0.5)
sys.exit(child.returncode)
"""


@dataclass(frozen=True)
class Observation:
    state: str
    application_id: str | None = None
    exit_code: int | None = None
    finished_at: datetime | None = None


def master() -> dict:
    with urlopen("http://127.0.0.1:8080/json/", timeout=5) as response:
        return json.load(response)


def docker(*args: str) -> str:
    return subprocess.run(
        ["docker", *args],
        check=True,
        timeout=20,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ).stdout.strip()


def command(run: dict) -> list[str]:
    spec = run["approved_specification"]
    env = spec["environment"]
    settings = spec["settings"]
    name = run["driver_name"]
    job = checkout(run, create=False).resolve() / spec["job"]
    if job.is_symlink() or not job.is_file():
        raise ValueError("Expected the pinned benchmark source")
    snapshot = spec["snapshot"]["name"]
    source = Path("data").resolve()
    arguments = []
    configs = []
    match run["benchmark"]:
        case "sessionize":
            partitions = settings["spark.sql.shuffle.partitions"]
            configs = [
                "--conf",
                f"spark.sql.optimizer.windowGroupLimitThreshold={env['window_group_limit_threshold']}",
            ]
            arguments = ["--position", settings["session.cap.position"], "--cap", str(env["cap"])]
        case "join":
            partitions = env["shuffle_partitions"]
            threshold = "spark.sql.adaptive.autoBroadcastJoinThreshold"
            configs = [
                "--conf",
                f"spark.sql.adaptive.enabled={str(env['adaptive_enabled']).lower()}",
                "--conf",
                f"spark.sql.autoBroadcastJoinThreshold={env['static_broadcast_threshold']}",
                "--conf",
                f"{threshold}={settings[threshold]}",
            ]
        case "files":
            partitions = env["shuffle_partitions"]
            arguments = ["--partitions", str(settings["output.partitions"])]
        case "transform":
            partitions = settings["spark.sql.shuffle.partitions"]
            arguments = ["--transform", json.dumps(spec["imported"]["transform"], sort_keys=True)]
        case _:
            raise ValueError("Unknown benchmark")
    return [
        "run",
        "--detach",
        "--pull=never",
        "--name",
        name,
        "--network",
        "spillway_default",
        "--label",
        f"spillway.approval={run['approval_digest']}",
        "--mount",
        f"type=bind,src={source},dst=/data,readonly",
        "--mount",
        f"type=bind,src={job},dst=/job.py,readonly",
        "--volume",
        "spillway_events:/events",
        "--volume",
        "spillway_outputs:/outputs",
        "--entrypoint",
        "/usr/bin/python3",
        env["image"],
        "-c",
        DRIVER,
        str(run["deadline"].timestamp()),
        str(spec["max_runtime_seconds"]),
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--name",
        name,
        "--driver-memory",
        f"{env['driver_memory_mib']}m",
        "--executor-memory",
        f"{env['executor_memory_mib']}m",
        "--executor-cores",
        str(env["executor_cores"]),
        "--total-executor-cores",
        str(env["executor_count"] * env["executor_cores"]),
        "--conf",
        f"spark.driver.host={name}",
        "--conf",
        "spark.eventLog.enabled=true",
        "--conf",
        "spark.eventLog.dir=file:///events",
        "--conf",
        f"spark.sql.session.timeZone={env['timezone']}",
        "--conf",
        f"spark.sql.shuffle.partitions={partitions}",
        "--conf",
        f"spark.sql.adaptive.coalescePartitions.enabled={str(env['adaptive_coalescing']).lower()}",
        *configs,
        "/job.py",
        "--input",
        (
            f"/data/snapshots/{snapshot}/input.parquet"
            if snapshot.startswith("upload-")
            else f"/data/snapshots/{snapshot}/event_date=*/event_hour=*/*.parquet"
        ),
        "--output",
        spec["output"],
        *arguments,
    ]


class DockerRunner:
    def launch(self, run: dict) -> None:
        docker(*command(run))

    def inspect(self, run: dict, *, stop: bool) -> Observation:
        name = run["driver_name"]
        info = json.loads(docker("container", "inspect", name))[0]
        if info["Config"]["Labels"].get("spillway.approval") != run["approval_digest"]:
            raise ValueError("Driver approval label mismatch")
        state = info["State"]
        if state["Status"] == "running" and stop:
            docker("stop", "--time", "5", info["Id"])
            return self.inspect(run, stop=False)
        if state["Status"] not in ("running", "exited"):
            raise ValueError(f"Uncertain driver state: {state['Status']}")
        app_id = run["application_id"]
        if not app_id:
            match = re.search(r"\bapp-\d+-\d+\b", docker("logs", info["Id"]))
            app_id = match.group() if match else None
        if state["Status"] == "running":
            return Observation("running", app_id)
        if any(app["name"] == name for app in master()["activeapps"]):
            return Observation("draining", app_id)
        return Observation(
            "exited", app_id, state["ExitCode"], datetime.fromisoformat(state["FinishedAt"])
        )
