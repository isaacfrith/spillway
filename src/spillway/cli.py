import json
from pathlib import Path
from typing import Annotated
from urllib.error import URLError
from urllib.request import urlopen

import typer
from rich import print

from spillway.events import PROFILES, generate
from spillway.validation import validate

app = typer.Typer(no_args_is_help=True)
data = typer.Typer()
app.add_typer(data, name="data")


@app.command("validate")
def validate_output(snapshot: Path, output: Path, cap: int = 10_000) -> None:
    """Verify a completed FZ-001 output against its original snapshot."""
    try:
        count = validate(snapshot, output, cap)
    except (ValueError, OSError) as exc:
        typer.echo(f"Validation failed: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    print(f"Verified {count:,} sessions")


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
