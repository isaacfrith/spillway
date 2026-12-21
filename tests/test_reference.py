import pytest

from spillway.reference import Event, reference


def test_boundary_ties_and_short_sessions() -> None:
    rows = [
        Event(1, 20, 9, "late"),
        Event(1, 10, 3, "abc"),
        Event(1, 20, 4, "xy"),
        Event(2, 15, 8, ""),
    ]
    assert reference(rows, 2) == {1: (2, 10, 7, 5), 2: (1, None, 8, 0)}
    assert reference(rows, 3)[1] == (3, 10, 16, 9)


def test_duplicate_and_invalid_cap() -> None:
    event = Event(1, 20, 9, "late")
    with pytest.raises(ValueError, match="unique"):
        reference([event, event], 1)
    with pytest.raises(ValueError, match="positive"):
        reference([event], 0)
