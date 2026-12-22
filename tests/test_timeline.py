from spillway.comparison import execution_graphs, timeline


def test_graph_uses_sql_edges_and_explicit_task_references() -> None:
    sql = {
        "id": 4,
        "nodes": [
            {
                "nodeId": 4,
                "nodeName": "Scan parquet",
                "metrics": [{"name": "scan time", "value": "53 ms (stage 7.1: task 18)"}],
            },
            {"nodeId": 3, "nodeName": "WholeStageCodegen (1)"},
            {"nodeId": 1, "nodeName": "Filter"},
        ],
        "edges": [{"fromId": 4, "toId": 1}, {"fromId": 4, "toId": 99}],
    }
    graph = execution_graphs([sql])[0]
    assert graph["edges"] == [[4, 1]]
    assert [n["name"] for n in graph["nodes"]] == ["Scan", "Filter"]
    assert [n["stages"] for n in graph["nodes"]] == [["7.1"], []]
    assert not execution_graphs([{**sql, "edges": []}])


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
