"""History Server measurements and per-execution adaptive plan evidence."""

import json
import re
import subprocess


def capture(app_id: str) -> dict:
    if not re.fullmatch(r"app-\d+-\d+", app_id):
        raise ValueError("Expected a standalone Spark application ID")
    result = subprocess.run(
        ["uv", "run", "--script", "tools/check_mcp.py", "--capture", app_id],
        capture_output=True,
        check=True,
        text=True,
        timeout=90,
    )
    raw = json.loads(result.stdout)
    if raw["application"]["id"] != app_id or not raw["application"]["attempts"][0]["completed"]:
        raise ValueError("Application history is incomplete or mismatched")
    return raw


def operators(section: str) -> list[str]:
    """Extract plan tree operators, excluding IDs, statistics and expression details."""
    names = []
    for line in section.splitlines():
        match = re.match(r"^[\s|:+*\-]*([A-Za-z][\w]*)\b.*?\(\d+\)(?:,.*)?\s*$", line)
        if match:
            names.append(match[1])
    return names


def plan_evidence(execution: dict) -> dict:
    plan = execution.get("planDescription") or ""
    evidence = {"execution": execution["id"], "runtime_broadcasts": None}
    if execution.get("status") != "COMPLETED" or "isFinalPlan=true" not in plan:
        return evidence
    _, _, final = plan.partition("== Final Plan ==")
    final, _, initial = final.partition("== Initial Plan ==")
    before = operators(initial.split("\n\n", 1)[0])
    after = operators(final)
    if before and after:
        evidence.update(
            initial=before,
            final=after,
            runtime_broadcasts=after.count("BroadcastHashJoin") - before.count("BroadcastHashJoin"),
        )
    return evidence


def summarize(raw: dict) -> dict:
    stages = [s for s in raw["stages"] if s["status"] != "SKIPPED"]
    keys = {(s["stageId"], s["attemptId"]) for s in stages}
    if len(keys) != len(stages):
        raise ValueError("Duplicate stage attempt")

    def total(field: str) -> int | None:
        if not stages or any(s.get(field) is None for s in stages):
            return None
        return sum(s[field] for s in stages)

    details = []
    for stage in stages:
        distribution = stage.get("taskMetricsDistributions") or {}
        durations = dict(
            zip(distribution.get("quantiles", []), distribution.get("duration", []), strict=False)
        )
        median, tail = durations.get(0.5), durations.get(0.99)
        details.append(
            {
                "stage": stage["stageId"],
                "attempt": stage["attemptId"],
                "disk_spill_bytes": stage.get("diskBytesSpilled"),
                "p50_ms": median,
                "p99_ms": tail,
                "p99_p50": tail / median if median and tail is not None else None,
            }
        )
    attempt = raw["application"]["attempts"][0]
    return {
        "source": "Spark History Server REST; disk spill cross-checked with Kubeflow MCP",
        "spark_version": attempt.get("appSparkVersion"),
        "metrics": {
            "disk_spill_bytes": total("diskBytesSpilled"),
            "memory_spill_bytes": total("memoryBytesSpilled"),
            "failed_tasks": total("numFailedTasks"),
            "stage_retries": sum(s["attemptId"] > 0 for s in stages) if stages else None,
            "shuffle_read_bytes": total("shuffleReadBytes"),
            "shuffle_write_bytes": total("shuffleWriteBytes"),
            "duration_ms": attempt.get("duration"),
        },
        "stages": details,
        "plans": [plan_evidence(execution) for execution in raw["sql"]],
    }
