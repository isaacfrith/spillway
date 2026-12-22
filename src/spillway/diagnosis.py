"""Evaluate a closed set of measured symptoms against reviewed tuning rules."""

from pathlib import Path
from typing import Literal
from uuid import UUID

import yaml
from pydantic import Field, TypeAdapter
from sqlalchemy import Connection

from spillway import comparison, storage
from spillway.domain import Catalogue, Prediction, StrictModel, Variant
from spillway.worktrees import git


class Rule(StrictModel):
    id: str
    metric: Literal["max_task_p99_p50", "disk_spill_bytes", "max_runtime_broadcasts"]
    above: int = Field(ge=0)
    require_balanced_tasks: bool = False
    hypothesis: str
    alternatives: list[str]
    knob: str | None = None
    value: str | int | None = None


class Suggestion(StrictModel):
    rule_id: str
    hypothesis: str = Field(min_length=1, max_length=2000)
    prediction: Prediction


def evaluate(run: dict, catalogue: Catalogue, rules: list[Rule]) -> dict:
    summary = run.get("summary") or {}
    ratios = [s["p99_p50"] for s in summary.get("stages", []) if s["p99_p50"] is not None]
    broadcasts = [
        p["runtime_broadcasts"]
        for p in summary.get("plans", [])
        if p["runtime_broadcasts"] is not None
    ]
    evidence = {
        "max_task_p99_p50": max(ratios, default=None),
        "disk_spill_bytes": summary.get("metrics", {}).get("disk_spill_bytes"),
        "max_runtime_broadcasts": max(broadcasts, default=None),
    }
    eligible = (
        run["execution"] == "succeeded"
        and run["correctness"] == "passed"
        and run["metrics"] == "complete"
        and not run["overlap"]
        and (evidence["disk_spill_bytes"] or 0) > 0
    )
    findings = []
    limits = [rule.above for rule in rules if rule.metric == "max_task_p99_p50"]
    balanced = bool(
        limits and ratios and len(ratios) == len(summary["stages"]) and max(ratios) <= min(limits)
    )
    if len({rule.id for rule in rules}) != len(rules):
        raise ValueError("Duplicate diagnostic rule ID")
    for rule in rules:
        measured = evidence[rule.metric]
        if measured is None or measured <= rule.above:
            continue
        if rule.require_balanced_tasks and not balanced:
            continue
        change = None
        if eligible and rule.knob and rule.value is not None:
            knob = catalogue.knobs.get(rule.knob)
            if not knob or not knob.accepts(rule.value):
                raise ValueError("Rule references an invalid knob or value")
            current = run["settings"][rule.knob]
            if current != rule.value and (not isinstance(rule.value, int) or rule.value > current):
                change = {rule.knob: rule.value}
        findings.append(
            {
                "rule_id": rule.id,
                "metric": rule.metric,
                "observed": measured,
                "above": rule.above,
                "hypothesis": rule.hypothesis,
                "alternatives": rule.alternatives,
                "change": change,
                "catalogue_gap": rule.knob is None,
            }
        )
    return {"evidence": evidence, "eligible": eligible, "findings": findings}


def diagnose(db: Connection, key: UUID) -> dict:
    run = comparison.report(db, key)
    if run["benchmark"] != "sessionize":
        return {
            "evidence": run["summary"].get("metrics", {}),
            "eligible": False,
            "findings": [],
            "reason": "No reviewed tuning rules for this benchmark",
        }
    catalogue = Catalogue.load()
    if catalogue.digest != run["catalogue_digest"]:
        raise ValueError("Knob catalogue differs from this experiment")
    # Use the rule version that was committed when the baseline was proposed.
    source = git(Path.cwd(), "show", f"{run['source_revision']}:catalog/rules.yaml")
    rules = TypeAdapter(list[Rule]).validate_python(yaml.safe_load(source))
    return evaluate(run, catalogue, rules)


def suggest(db: Connection, key: UUID, suggestion: Suggestion) -> dict:
    for finding in diagnose(db, key)["findings"]:
        if finding["rule_id"] == suggestion.rule_id and finding["change"]:
            variant = Variant(
                changes=finding["change"],
                hypothesis=suggestion.hypothesis,
                prediction=suggestion.prediction,
            )
            return storage.propose(db, key, variant)
    raise ValueError("No eligible change for this rule and parent")
