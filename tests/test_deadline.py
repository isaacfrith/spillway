import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from spillway.deadline import supervise


@pytest.mark.parametrize("clock", [[1000], [10, 1000], [10, 11, 12]])
def test_plan_expiry_and_resume(clock: list[int]) -> None:
    start, cancel = AsyncMock(), AsyncMock()
    with patch("spillway.deadline.time.time", side_effect=clock):
        run = supervise(
            plan_end_epoch=100,
            run_limit_seconds=30,
            start=start,
            finished=AsyncMock(return_value=True),
            cancel=cancel,
        )
        if len(clock) == 3:
            asyncio.run(run)
        else:
            with pytest.raises(TimeoutError):
                asyncio.run(run)
    assert start.await_count == int(len(clock) > 1)
    assert cancel.await_count == int(len(clock) == 2)
