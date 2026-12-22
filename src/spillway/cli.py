import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated
from urllib.error import URLError
from urllib.request import urlopen
from uuid import UUID

import httpx
import typer
import yaml
from rich import print
from rich.table import Table

from spillway.domain import Benchmark, Metric
from spillway.endpoint import api_url
from spillway.events import PROFILES, generate
from spillway.validation import validate

app = typer.Typer(no_args_is_help=True)
data = typer.Typer()
app.add_typer(data, name="data")
experiment = typer.Typer()
variant = typer.Typer()
app.add_typer(experiment, name="experiment")
app.add_typer(variant, name="variant")
log = typer.Typer()
app.add_typer(log, name="log")
plan = typer.Typer()
app.add_typer(plan, name="plan")


@plan.command("prepare")
def prepare_plan(path: Path) -> None:
    """Create a baseline and up to five unapproved siblings from YAML."""
    try:
        body = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    if not isinstance(body, dict):
        raise typer.BadParameter("Expected a YAML mapping")
    request("/plans", body)


@plan.command("show")
def show_plan(plan_id: UUID) -> None:
    """Inspect the plan, its members and recorded outcomes."""
    request(f"/plans/{plan_id}")


@plan.command("start")
def start_plan(plan_id: UUID, minutes: Annotated[int, typer.Option(min=1, max=180)] = 60) -> None:
    """Review, approve and queue a whole bounded plan in one decision."""
    token = os.environ.get("SPILLWAY_OPERATOR_TOKEN")
    if not token:
        raise typer.BadParameter("Operator token required")
    expires = int(time.time()) + minutes * 60
    review = fetch(f"/plans/{plan_id}/review?expires_epoch={expires}")
    envelope = review["envelope"]
    first = envelope["runs"][0]["envelope"]
    typer.echo(json.dumps({k: v for k, v in envelope.items() if k != "runs"}, indent=2))
    typer.echo(json.dumps(first, indent=2))
    common = (
        "snapshot",
        "environment",
        "revision",
        "catalogue_sha256",
        "job",
        "max_runtime_seconds",
        "expires_epoch",
        "experiment",
    )
    for member in envelope["runs"][1:]:
        row = member["envelope"]
        if any(row[name] != first[name] for name in common):
            raise typer.BadParameter("Plan inputs or limits differ between runs")
        typer.echo(json.dumps({k: v for k, v in row.items() if k not in common}, indent=2))
    deadline = datetime.fromtimestamp(expires, UTC).isoformat()
    typer.confirm(
        f"Approve and queue exactly {envelope['max_runs']} runs until {deadline}?", abort=True
    )
    result = fetch(
        f"/plans/{plan_id}/start",
        {"digest": review["digest"], "expires_epoch": expires},
        token=token,
    )
    typer.echo(json.dumps(result, indent=2))


@plan.command("cancel")
def cancel_plan(plan_id: UUID, reason: Annotated[str, typer.Option()]) -> None:
    """Cancel pending members and request termination of active drivers."""
    token = os.environ.get("SPILLWAY_OPERATOR_TOKEN")
    if not token:
        raise typer.BadParameter("Operator token required")
    result = fetch(f"/plans/{plan_id}/cancel", {"reason": reason}, token=token)
    typer.echo(json.dumps(result, indent=2))


@log.command("rebuild")
def rebuild() -> None:
    """Rebuild and locally commit only the notebook's generated results."""
    token = os.environ.get("SPILLWAY_OPERATOR_TOKEN")
    if not token:
        raise typer.BadParameter("Operator token required")
    typer.echo(json.dumps(fetch("/log/rebuild", {}, token=token)))


@app.command("compare")
def compare(run_id: UUID, as_json: Annotated[bool, typer.Option("--json")] = False) -> None:
    """Compare with the parent and original baseline using stored evidence only."""
    result = fetch(f"/runs/{run_id}/compare")
    if as_json:
        typer.echo(json.dumps(result, indent=2))
        return
    typer.echo(f"{run_id}: {result['execution']} | correctness: {result['correctness']}")
    typer.echo(f"Prediction: {result['verdict']} | {result['evidence']}")
    if change := result["change"]:
        typer.echo(f"Change: {change['key']}: {change['from']} → {change['to']}")
    for plan in result["summary"].get("plans", []):
        net = plan["runtime_broadcasts"]
        label = "unknown" if net is None else f"{net:+d}"
        typer.echo(f"SQL {plan['execution']}: adaptive broadcast hash join count change: {label}")
    if not result["parent"] and not result["original_baseline"]:
        typer.echo(json.dumps(result["summary"].get("metrics", {}), indent=2))
    shown = set()
    for relation in ("parent", "original_baseline"):
        comparison = result[relation]
        if comparison is None:
            continue
        if comparison["reference_id"] in shown:
            typer.echo("The parent is the original baseline.")
            continue
        shown.add(comparison["reference_id"])
        table = Table(
            "Metric",
            "Reference",
            "Observed",
            "Δ",
            "Quality",
            title=f"{relation}: {comparison['reference_id']}",
        )
        for metric, values in comparison["metrics"].items():
            percent = values["percent"]
            delta = values["delta"]
            label = "—" if delta is None else f"{delta:+,}"
            if percent is not None:
                label += f" ({percent:+.1f}%)"
            table.add_row(
                metric,
                *(
                    "—" if values[k] is None else f"{values[k]:,}"
                    for k in ("reference", "observed")
                ),
                label,
                values["quality"],
            )
        print(table)


@app.command("diagnose")
def diagnose(run_id: UUID) -> None:
    """Explain measured symptoms using the experiment's committed rules."""
    request(f"/runs/{run_id}/diagnosis")


def fetch(path: str, body: dict | None = None, *, token: str | None = None) -> dict:
    try:
        response = httpx.request(
            "GET" if body is None else "POST",
            f"{api_url()}{path}",
            json=body,
            headers={"Authorization": f"Bearer {token}"} if token else {},
            timeout=120,
            trust_env=False,
        )
        response.raise_for_status()
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except httpx.HTTPStatusError as exc:
        typer.echo(exc.response.text, err=True)
        raise typer.Exit(1) from exc
    except httpx.HTTPError as exc:
        typer.echo(f"Proposal API unavailable: {exc}", err=True)
        raise typer.Exit(1) from exc
    return response.json()


def request(path: str, body: dict | None = None) -> None:
    typer.echo(json.dumps(fetch(path, body), indent=2))


@app.command("approve")
def approve(run_id: UUID, minutes: Annotated[int, typer.Option(min=1, max=180)] = 30) -> None:
    """Review a single proposal and authorise it until an absolute deadline."""
    token = os.environ.get("SPILLWAY_OPERATOR_TOKEN")
    if not token:
        raise typer.BadParameter("Operator token required in the trusted operator environment")
    expires = int(time.time()) + minutes * 60
    review = fetch(f"/runs/{run_id}/review?expires_epoch={expires}")
    typer.echo(json.dumps(review, indent=2))
    deadline = datetime.fromtimestamp(expires, UTC).isoformat()
    typer.confirm(f"Approve this single execution until {deadline}?", abort=True)
    result = fetch(
        f"/runs/{run_id}/approve",
        {"digest": review["digest"], "expires_epoch": expires},
        token=token,
    )
    typer.echo(json.dumps(result, indent=2))


@app.command("queue")
def queue(run_id: UUID) -> None:
    """Queue an already approved run after rechecking the frozen inputs."""
    request(f"/runs/{run_id}/queue", {})


@app.command("cancel")
def cancel(run_id: UUID, reason: Annotated[str, typer.Option()]) -> None:
    """Request cancellation and preserve the reason in the run record."""
    token = os.environ.get("SPILLWAY_OPERATOR_TOKEN")
    if not token:
        raise typer.BadParameter("Operator token required")
    result = fetch(f"/runs/{run_id}/cancel", {"reason": reason}, token=token)
    typer.echo(json.dumps(result, indent=2))


@experiment.command("create")
def create(
    name: str, snapshot: Annotated[str, typer.Option()], benchmark: Benchmark = "sessionize"
) -> None:
    """Propose a baseline for an existing snapshot."""
    request("/experiments", {"name": name, "snapshot": snapshot, "benchmark": benchmark})


@variant.command("new")
def new(
    parent: Annotated[UUID, typer.Option("--from")],
    changes: Annotated[list[str], typer.Option("--set")],
    hypothesis: Annotated[str, typer.Option()],
    reduction: Annotated[int, typer.Option("--reduction", "--spill-reduction", min=1, max=100)],
    metric: Metric = "disk_spill_bytes",
) -> None:
    """Propose a single typed change against a parent run."""
    values = {}
    for item in changes:
        key, _, value = item.partition("=")
        if not key or not value or key in values:
            raise typer.BadParameter("Use distinct --set key=value arguments")
        values[key] = int(value) if value.removeprefix("-").isdecimal() else value
    request(
        f"/runs/{parent}/variants",
        {
            "changes": values,
            "hypothesis": hypothesis,
            "prediction": {"metric": metric, "reduction_percent": reduction},
        },
    )


@app.command("runs")
def runs(limit: Annotated[int, typer.Option(min=1, max=100)] = 20) -> None:
    """List recent runs with execution, correctness and metrics statuses."""
    request(f"/runs?limit={limit}")


@app.command("show")
def show(run_id: UUID) -> None:
    """Read a persisted run."""
    request(f"/runs/{run_id}")


@app.command("repeat")
def repeat(run_id: UUID) -> None:
    """Propose a new execution with an existing specification."""
    request(f"/runs/{run_id}/repeat", {})


@app.command("validate")
def validate_output(
    snapshot: Path, output: Path, cap: int = 10_000, benchmark: Benchmark = "sessionize"
) -> None:
    """Verify a completed benchmark output against its original snapshot."""
    try:
        count = validate(snapshot, output, cap, benchmark=benchmark)
    except (ValueError, OSError) as exc:
        typer.echo(f"Validation failed: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    print(f"Verified {count:,} rows")


@data.command("generate")
def generate_data(
    profile: str = "tiny",
    seed: Annotated[int, typer.Option(min=0, max=2**31 - 1)] = 42,
    payload_width: Annotated[int, typer.Option(min=0, max=4096)] = 128,
) -> None:
    """Create a new immutable local input snapshot."""
    if profile not in PROFILES:
        raise typer.BadParameter(f"Choose one of {', '.join(PROFILES)}")
    try:
        path = generate(Path("data/snapshots"), profile, seed, payload_width)
    except FileExistsError as exc:
        raise typer.BadParameter(f"Refusing to overwrite {exc.filename}") from exc
    print(path)


@app.command()
def preflight() -> None:
    """Check local Spark worker registration and History Server reachability."""
    try:
        with urlopen("http://127.0.0.1:8080/json/", timeout=5) as response:
            workers = json.load(response)["aliveworkers"]
        with urlopen("http://127.0.0.1:18080/api/v1/applications", timeout=5) as response:
            applications = json.load(response)
        if workers < 1 or not isinstance(applications, list):
            raise ValueError("Expected a live worker and an application list")
    except (URLError, OSError, KeyError, TypeError, ValueError) as exc:
        print(f"[red]Preflight failed:[/] {exc}")
        raise typer.Exit(1) from exc
    print(f"Live workers: {workers} | History Server applications: {len(applications)}")
