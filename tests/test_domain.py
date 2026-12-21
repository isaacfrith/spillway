import pytest
from pydantic import ValidationError

from spillway.domain import Catalogue, Variant

CAP = "session.cap.position"
PARTITIONS = "spark.sql.shuffle.partitions"


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({}, "found 0"),
        ({CAP: "after_window"}, "found 0"),
        ({PARTITIONS: 64, CAP: "before_window"}, "found 2"),
        ({"unknown": 1}, "Unknown knob"),
        ({PARTITIONS: 2001}, "Invalid value"),
        ({PARTITIONS: "32"}, "Invalid value"),
        ({CAP: "elsewhere"}, "Invalid value"),
    ],
)
def test_rejections(changes: dict, reason: str) -> None:
    catalogue = Catalogue.load()
    with pytest.raises(ValueError, match=reason):
        catalogue.derive(catalogue.defaults(), changes)


def test_derive_keeps_parent_settings() -> None:
    catalogue = Catalogue.load()
    parent = catalogue.defaults()
    _, child = catalogue.derive(parent, {PARTITIONS: 64})
    key, grandchild = catalogue.derive(child, {CAP: "before_window"})
    assert key == CAP
    assert grandchild == {PARTITIONS: 64, CAP: "before_window"}
    assert parent[PARTITIONS] == 32
    assert child[CAP] == "after_window"


@pytest.mark.parametrize("value", [None, True, 32.0, {"nested": 32}])
def test_reject_untyped_values(value: object) -> None:
    with pytest.raises(ValidationError):
        Variant.model_validate(
            {
                "changes": {PARTITIONS: value},
                "hypothesis": "Spread shuffle work",
                "prediction": {"reduction_percent": 10},
            }
        )
