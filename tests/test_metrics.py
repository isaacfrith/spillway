import pytest

from spillway.comparison import differences, verdict
from spillway.metrics import plan_evidence, summarize


def test_retry_totals_and_missing_values() -> None:
    stage = {
        "stageId": 2,
        "attemptId": 0,
        "status": "FAILED",
        "diskBytesSpilled": 80,
        "numFailedTasks": 1,
        "taskMetricsDistributions": {"duration": [0, 100], "quantiles": [0.5, 0.99]},
    }
    raw = {
        "application": {"attempts": [{"duration": 400}]},
        "sql": [],
        "stages": [
            stage,
            {**stage, "status": "COMPLETE", "attemptId": 1, "diskBytesSpilled": 20},
            {**stage, "status": "SKIPPED", "stageId": 3},
        ],
    }
    summary = summarize(raw)
    assert summary["metrics"]["disk_spill_bytes"] == 100
    assert summary["metrics"]["stage_retries"] == 1
    assert summary["metrics"]["memory_spill_bytes"] is None
    assert summary["stages"][0]["p99_p50"] is None
    with pytest.raises(ValueError, match="Duplicate"):
        summarize({**raw, "stages": [stage, stage]})


def test_adaptive_broadcast_requires_both_plans() -> None:
    plan = """AdaptiveSparkPlan (19)
    +- == Final Plan ==
       +- * BroadcastHashJoin Inner BuildRight (14)
    +- == Initial Plan ==
       +- SortMergeJoin Inner (2)

    (14) BroadcastHashJoin
    Arguments: isFinalPlan=true"""
    sql = {"id": 9, "status": "COMPLETED", "planDescription": plan}
    result = plan_evidence(sql)
    assert result["runtime_broadcasts"] == 1
    assert result["initial"] == ["SortMergeJoin"]
    assert plan_evidence({**sql, "status": "FAILED"})["runtime_broadcasts"] is None
    assert plan_evidence({**sql, "planDescription": ""})["runtime_broadcasts"] is None


@pytest.mark.parametrize(
    ("original", "observed", "overlap", "correctness", "quality", "outcome"),
    [
        (100, 50, False, "passed", "comparable", "supported"),
        (100, 60, False, "passed", "comparable", "refuted"),
        (0, 0, False, "passed", "comparable", "inconclusive"),
        (100, None, False, "passed", "insufficient_data", "inconclusive"),
        (100, 0, True, "passed", "qualified", "inconclusive"),
        (100, 0, False, "failed", "incomparable", "invalid"),
    ],
)
def test_prediction_quality(
    original: int, observed: int | None, overlap: bool, correctness: str, quality: str, outcome: str
) -> None:
    parent = {
        "id": "r1",
        "experiment_id": "e1",
        "execution": "succeeded",
        "snapshot": {},
        "correctness": "passed",
        "approved_specification": {},
        "overlap": False,
        "summary": {"metrics": {"disk_spill_bytes": original}, "spark_version": "3.5.5"},
    }
    run = {
        **parent,
        "id": "r2",
        "correctness": correctness,
        "overlap": overlap,
        "prediction": {"reduction_percent": 50},
        "summary": {"metrics": {"disk_spill_bytes": observed}, "spark_version": "3.5.5"},
    }
    diff = differences(run, parent)
    assert diff["metrics"]["disk_spill_bytes"]["quality"] == quality
    assert verdict(run, diff) == outcome
