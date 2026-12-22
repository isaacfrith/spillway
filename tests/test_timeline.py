from spillway.comparison import timeline


def test_union_and_missing_evidence() -> None:
    def stage(i: int, a: int, b: int) -> dict:
        return {
            "stageId": i,
            "attemptId": 0,
            "submissionTime": f"1970-01-01T00:00:00.{a:03}GMT",
            "completionTime": f"1970-01-01T00:00:00.{b:03}GMT",
        }

    stages = [stage(3, 60, 90), stage(2, 20, 50), stage(1, 10, 35), {"status": "SKIPPED"}]
    data = timeline(stages, 0, 100)
    assert data["parts"] == {"before": 10, "active": 70, "between": 10, "after": 10}
    assert [s["stage"] for s in data["stages"]] == [1, 2, 3]
    assert not timeline(stages + [{}], 0, 100)
    assert not timeline(stages, 0, 80)
    assert not timeline(stages, None, 100)
