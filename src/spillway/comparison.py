"""Compute comparisons from durable snapshots without contacting Spark."""

import re
from datetime import datetime
from uuid import UUID

from sqlalchemy import Connection, text

from spillway import storage


def execution_graphs(executions: list[dict]) -> list[dict]:
    """Keep recorded SQL edges, operator counters and explicit task references."""
    graphs = []
    for sql in executions:
        nodes = {n["nodeId"]: n for n in sql.get("nodes", []) if isinstance(n.get("nodeId"), int)}
        edges = [
            [e["fromId"], e["toId"]]
            for e in sql.get("edges", [])
            if e.get("fromId") in nodes and e.get("toId") in nodes
        ]
        # Spark also lists codegen containers without any graph edges.
        connected = {n for pair in edges for n in pair}
        operators = []
        for key, node in nodes.items():
            if key not in connected and len(nodes) > 1:
                continue
            name = node.get("nodeName", "").split(" ", 1)[0]
            if not re.fullmatch(r"[A-Za-z0-9_]+", name):
                name = "Operator"
            counters = []
            refs = set()
            for metric in node.get("metrics", []):
                value = str(metric.get("value") or "")
                refs.update(re.findall(r"\(stage (\d+\.\d+): task \d+\)", value))
                if value:
                    counters.append([metric["name"], value])
            operators.append({"id": key, "name": name, "metrics": counters, "stages": sorted(refs)})
        if operators:
            graphs.append({"execution": sql["id"], "nodes": operators, "edges": edges})
    return graphs


def timeline(stages: list[dict], start: int | None, duration: int | None) -> dict:
    """Partition wall time by the union of recorded stage intervals."""
    if start is None or not duration or duration < 0:
        return {}
    rows = []

    def offset(value: str) -> int:
        stamp = datetime.fromisoformat(value.replace("GMT", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError("Missing time zone")
        return round(stamp.timestamp() * 1000) - start

    for stage in stages:
        if stage.get("status") == "SKIPPED":
            continue
        try:
            begin = offset(stage["submissionTime"])
            end = offset(stage["completionTime"])
        except (KeyError, AttributeError, ValueError):
            return {}
        if not 0 <= begin <= end <= duration:
            return {}
        rows.append(
            {
                "stage": stage["stageId"],
                "attempt": stage["attemptId"],
                "start": begin,
                "end": end,
                **{
                    key: stage.get(key)
                    for key in (
                        "status",
                        "numTasks",
                        "inputRecords",
                        "outputRecords",
                        "shuffleReadRecords",
                        "shuffleWriteRecords",
                        "shuffleReadBytes",
                        "shuffleWriteBytes",
                        "diskBytesSpilled",
                    )
                },
            }
        )
    if not rows:
        return {}
    rows.sort(key=lambda row: row["start"])
    first = cursor = rows[0]["start"]
    active = 0
    for row in rows:
        active += max(0, row["end"] - max(cursor, row["start"]))
        cursor = max(cursor, row["end"])
    return {
        "stages": rows,
        "duration": duration,
        "parts": {
            "before": first,
            "active": active,
            "between": cursor - first - active,
            "after": duration - cursor,
        },
    }


def report(db: Connection, key: UUID) -> dict:
    run = storage.read_run(db, key)
    saved = db.execute(
        text("""
        SELECT summary,raw->'stages',raw#>'{application,attempts,0,startTimeEpoch}',raw->'sql'
        FROM metric_snapshots WHERE run_id=:key
    """),
        {"key": key},
    ).first()
    run["summary"] = saved[0] if saved else {}
    if saved:
        run["summary"]["graphs"] = execution_graphs(saved[3] or [])
        run["summary"]["timeline"] = timeline(
            saved[1] or [], saved[2], saved[0].get("metrics", {}).get("duration_ms")
        )
    if run["benchmark"] == "files":
        run["summary"].setdefault("metrics", {})["output_files"] = run["output_files"]
        run["summary"]["output_files_source"] = "Validated Parquet files in the retained output"
    run["overlap"] = db.scalar(
        text("""
        SELECT EXISTS (
            SELECT 1 FROM runs a JOIN runs b ON b.id <> a.id
            WHERE a.id=:key AND b.dispatch_at < a.finished_at
              AND (b.finished_at IS NULL OR b.finished_at > a.dispatch_at)
        )
    """),
        {"key": key},
    )
    return run


def differences(run: dict, reference: dict) -> dict:
    a, b = reference["summary"], run["summary"]
    left, right = a.get("metrics", {}), b.get("metrics", {})
    invalid = any(
        item["execution"] != "succeeded" or item["correctness"] == "failed"
        for item in (run, reference)
    )
    valid = all(item["correctness"] == "passed" for item in (run, reference))
    mismatch = (
        run["experiment_id"] != reference["experiment_id"]
        or run["snapshot"] != reference["snapshot"]
        or a.get("spark_version") != b.get("spark_version")
        or (run["approved_specification"] or {}).get("environment")
        != (reference["approved_specification"] or {}).get("environment")
    )
    rows = {}
    for metric in sorted(left.keys() | right.keys()):
        old, new = left.get(metric), right.get(metric)
        delta = percent = None
        if invalid or mismatch:
            quality = "incomparable"
        elif old is None or new is None or not valid:
            quality = "insufficient_data"
        else:
            quality = "qualified" if run["overlap"] or reference["overlap"] else "comparable"
            delta = new - old
            percent = 100 * delta / old if old else None
        rows[metric] = {
            "reference": old,
            "observed": new,
            "delta": delta,
            "percent": percent,
            "quality": quality,
        }
    return {
        "reference_id": str(reference["id"]),
        "overlap": run["overlap"] or reference["overlap"],
        "metrics": rows,
        "reference_plans": a.get("plans", []),
        "timeline": a.get("timeline", {}),
        "graphs": a.get("graphs", []),
        "availability": reference.get("metrics"),
    }


def verdict(run: dict, parent: dict | None) -> str:
    if not run["prediction"]:
        return "—"
    if run["correctness"] == "failed":
        return "invalid"
    metric = run["prediction"].get("metric", "disk_spill_bytes")
    change = (parent or {}).get("metrics", {}).get(metric, {})
    if change.get("quality") != "comparable" or change.get("percent") is None:
        return "inconclusive"
    return (
        "supported" if -change["percent"] >= run["prediction"]["reduction_percent"] else "refuted"
    )


def compare(db: Connection, key: UUID) -> dict:
    run = report(db, key)
    baseline = db.scalar(
        text("""
        SELECT r.id FROM runs r JOIN specifications s ON r.specification_id=s.id
        WHERE r.experiment_id=:exp AND s.parent_id IS NULL
        ORDER BY r.created_at, r.id LIMIT 1
    """),
        {"exp": run["experiment_id"]},
    )
    parent = differences(run, report(db, run["parent_id"])) if run["parent_id"] else None
    original = None
    if baseline and baseline != key:
        original = (
            parent if baseline == run["parent_id"] else differences(run, report(db, baseline))
        )
    return {
        "run_id": str(key),
        "benchmark": run["benchmark"],
        "execution": run["execution"],
        "correctness": run["correctness"],
        "availability": run["metrics"],
        "summary": run["summary"],
        "change": (run["approved_specification"] or {}).get("change"),
        "parent": parent,
        "original_baseline": original,
        "prediction": run["prediction"],
        "verdict": verdict(run, parent),
        "evidence": "Single observations; variability has not been established.",
    }
