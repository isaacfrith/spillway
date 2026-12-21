"""Host-side deadline checks for the local runner."""

import asyncio
import time
from collections.abc import Awaitable, Callable


async def supervise(
    *,
    plan_end_epoch: float,
    run_limit_seconds: float,
    start: Callable[[], Awaitable[None]],
    finished: Callable[[], Awaitable[bool]],
    cancel: Callable[[], Awaitable[None]],
) -> None:
    """Call cancel on expiry; the caller must reconcile termination before releasing capacity."""
    now = time.time()
    if not (plan_end_epoch > now and run_limit_seconds > 0):
        raise TimeoutError("Execution window closed")
    allowance = min(plan_end_epoch - now, run_limit_seconds)
    wall_end = now + allowance
    timer_end = time.monotonic() + allowance

    def remaining() -> float:
        return min(wall_end - time.time(), timer_end - time.monotonic())

    try:
        async with asyncio.timeout(allowance):
            await start()
            while remaining() > 0:
                if await finished():
                    if remaining() > 0:
                        return
                    break
                await asyncio.sleep(min(1, max(0, remaining())))
            raise TimeoutError("Host deadline exceeded")
    except TimeoutError:
        await cancel()
        raise
