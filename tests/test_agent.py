import asyncio
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import yaml
from pydantic import TypeAdapter

from spillway import agent
from spillway.diagnosis import Rule, evaluate
from spillway.domain import Catalogue


def findings(ratio: float | None, **overrides: object) -> list[dict]:
    catalogue = Catalogue.load()
    rules = TypeAdapter(list[Rule]).validate_python(
        yaml.safe_load(Path("catalog/rules.yaml").read_text())
    )
    run = {
        "settings": catalogue.defaults(),
        "overlap": False,
        "execution": "succeeded",
        "correctness": "passed",
        "metrics": "complete",
        "summary": {
            "metrics": {"disk_spill_bytes": 2**31},
            "stages": [{"p99_p50": ratio}],
            "plans": [{"runtime_broadcasts": 3}],
        },
    }
    return evaluate(run | overrides, catalogue, rules)["findings"]


def test_high_skew_excludes_partition_recommendation() -> None:
    skew, broadcasts = findings(11)
    assert skew["change"] == {"session.cap.position": "before_window"}
    assert broadcasts["catalogue_gap"] and broadcasts["change"] is None
    assert findings(10)[0]["change"] == {"spark.sql.shuffle.partitions": 64}
    assert all(not item["change"] for item in findings(None))


@pytest.mark.parametrize(
    "override",
    [
        {"overlap": True},
        {"execution": "failed"},
        {"correctness": "pending"},
        {"metrics": "partial"},
        {"correctness": "failed"},
    ],
)
def test_ineligible_runs_preserve_evidence_only(override: dict) -> None:
    observations = findings(20, **override)
    assert observations[0]["observed"] == 20
    assert all(not item["change"] for item in observations)


def test_blind_tool_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    assigned = uuid4()
    request = AsyncMock(
        return_value={"evidence": {"max_task_p99_p50": 11}, "findings": ["hidden-solution"]}
    )
    monkeypatch.setattr(agent, "call", request)

    async def check() -> None:
        normal = agent.build_server()
        assert {t.name for t in await normal.list_tools()} == {
            "inspect_run",
            "diagnose",
            "compare",
            "propose",
            "queue_approved",
        }
        blind = agent.build_server(assigned)
        assert [t.name for t in await blind.list_tools()] == ["observe"]
        observed = await blind.call_tool("observe", {})
        assert "max_task_p99_p50" in str(observed)
        assert "hidden-solution" not in str(observed)
        request.assert_awaited_once_with(assigned, "/diagnosis")

    asyncio.run(check())
