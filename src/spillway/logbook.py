"""A serialised writer for the generated section of the local experiment log."""

import os
import subprocess
from pathlib import Path
from uuid import uuid4

from sqlalchemy import Connection, text

from spillway.comparison import differences, report, verdict

LOG = Path("EXPERIMENTS.md")
MARKER = "<!-- spillway:generated -->"
END = "<!-- /spillway:generated -->"
HEADER = """## Worker runs

| Run | Benchmark | Parent | Revision | Change vs parent | Predicted reduction | Verdict | Disk spill | Output files | Failed tasks | Duration | Correctness | Execution | Metrics |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"""


def render(db: Connection) -> str:
    keys = db.scalars(
        text("""
        SELECT id FROM runs WHERE execution IN ('succeeded','failed','cancelled','rejected')
        ORDER BY finished_at, id
    """)
    )
    rows = []
    for key in keys:
        run = report(db, key)
        parent = differences(run, report(db, run["parent_id"])) if run["parent_id"] else None
        change = (run["approved_specification"] or {}).get("change")
        label = "baseline" if not run["parent_id"] else run["changed_key"]
        if change:
            label = f"{change['key']}: {change['from']} → {change['to']}"
        measurements = run["summary"].get("metrics", {})
        disk = measurements.get("disk_spill_bytes")
        duration = measurements.get("duration_ms")
        cells = [
            key,
            run["benchmark"],
            run["parent_id"],
            run["source_revision"][:7],
            label,
            f"{run['prediction']['metric']} ≥{run['prediction']['reduction_percent']}%"
            if run["prediction"]
            else None,
            verdict(run, parent),
            f"{disk:,} B" if disk is not None else None,
            run["output_files"],
            measurements.get("failed_tasks"),
            f"{duration / 1000:,.3f} s" if duration is not None else None,
            run["correctness"],
            run["execution"],
            run["metrics"],
        ]
        rows.append("| " + " | ".join("—" if x is None else str(x) for x in cells) + " |")
    return HEADER + "\n" + "\n".join(rows) + "\n" if rows else ""


def rebuild(db: Connection) -> bool:
    db.execute(text("SELECT pg_advisory_xact_lock(47712842)"))
    section = render(db)
    if not section:
        return False
    current = LOG.read_text()
    prefix, start, remainder = current.partition(MARKER)
    previous, end, suffix = remainder.partition(END)
    if (
        bool(start) != bool(end)
        or current.count(MARKER) != current.count(END)
        or current.count(MARKER) > 1
    ):
        raise ValueError("Check the generated notebook markers")
    if not start:
        prefix = prefix.rstrip() + "\n\n"
        suffix = "\n"
    generated = prefix + MARKER + "\n" + section + END + suffix
    if generated == current:
        return False

    def ids(markdown: str) -> set[str]:
        return {
            line.split("|")[1].strip() for line in markdown.splitlines() if line.startswith("| ")
        }

    if not ids(previous).issubset(ids(section)):
        raise ValueError("Existing notebook contains runs absent from this database")
    if subprocess.check_output(["git", "status", "--porcelain", "--", str(LOG)]):
        raise ValueError("Preserving uncommitted notebook edits")
    temporary = LOG.with_name(f".spillway-{uuid4().hex}.md")
    temporary.write_text(generated)
    os.replace(temporary, LOG)
    subprocess.run(
        ["git", "commit", "--only", "-m", "docs: refresh experiment results", "--", str(LOG)],
        check=True,
        capture_output=True,
        timeout=30,
    )
    return True
