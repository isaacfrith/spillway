"""Small-fixture oracle for FZ-001, independent of Spark."""

from collections import defaultdict
from collections.abc import Iterable
from itertools import pairwise
from typing import NamedTuple


class Event(NamedTuple):
    session: int
    timestamp_ms: int
    event_id: int
    payload: str


def reference(events: Iterable[Event], cap: int) -> dict[int, tuple[int, int | None, int, int]]:
    if cap < 1:
        raise ValueError("cap must be positive")
    groups: dict[int, list[Event]] = defaultdict(list)
    seen: set[int] = set()
    for item in events:
        if item.event_id in seen or None in item:
            raise ValueError("Expected unique event IDs and non-null fields")
        groups[item.session].append(item)
        seen.add(item.event_id)
    output = {}
    for key, rows in groups.items():
        kept = sorted(rows)[:cap]
        gaps = (b.timestamp_ms - a.timestamp_ms for a, b in pairwise(kept))
        output[key] = (
            len(kept),
            max(gaps, default=None),
            sum(e.event_id for e in kept),
            sum(len(e.payload) for e in kept),
        )
    return output
