"""Proposal invariants shared by all experiment clients."""

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, str_strip_whitespace=True)


class Choice(StrictModel):
    values: list[str]
    default: str

    def accepts(self, value: object) -> bool:
        return value in self.values


class Integer(StrictModel):
    minimum: int
    maximum: int
    default: int

    def accepts(self, value: object) -> bool:
        return type(value) is int and self.minimum <= value <= self.maximum


type Settings = dict[str, int | str]


@dataclass(frozen=True)
class Catalogue:
    digest: str
    knobs: dict[str, Choice | Integer]

    @classmethod
    def load(cls, path: Path = Path("catalog/knobs.yaml")) -> "Catalogue":
        raw = path.read_bytes()
        knobs = TypeAdapter(dict[str, Choice | Integer]).validate_python(yaml.safe_load(raw))
        if not knobs or any(not k.accepts(k.default) for k in knobs.values()):
            raise ValueError("Invalid knob catalogue defaults")
        return cls(hashlib.sha256(raw).hexdigest(), knobs)

    def defaults(self) -> Settings:
        return {key: knob.default for key, knob in self.knobs.items()}

    def derive(self, parent: Settings, changes: Settings) -> tuple[str, Settings]:
        if parent.keys() != self.knobs.keys():
            raise ValueError("Parent and catalogue settings differ")
        child = parent | changes
        for key, value in child.items():
            if key not in self.knobs:
                raise ValueError(f"Unknown knob: {key}")
            if not self.knobs[key].accepts(value):
                raise ValueError(f"Invalid value for {key}: {value!r}")
        changed = sorted(key for key in child if child[key] != parent[key])
        if len(changed) != 1:
            raise ValueError(
                f"Expected one change; found {len(changed)} ({', '.join(changed)}). "
                "Propose each change separately against the same parent."
            )
        return changed[0], child


type Builtin = Literal["sessionize", "join", "files"]
type Benchmark = Literal[Builtin, "transform"]
type Metric = Literal["disk_spill_bytes", "duration_ms", "output_files"]


@dataclass(frozen=True)
class Workload:
    job: str
    catalogue_path: str
    metric: Metric

    def catalogue(self, root: Path = Path(".")) -> Catalogue:
        return Catalogue.load(root / self.catalogue_path)


WORKLOADS = {
    "sessionize": Workload(
        "benchmarks/sessionize/job.py", "catalog/knobs.yaml", "disk_spill_bytes"
    ),
    "join": Workload("benchmarks/join/job.py", "catalog/join.yaml", "duration_ms"),
    "files": Workload("benchmarks/files/job.py", "catalog/files.yaml", "output_files"),
    "transform": Workload("benchmarks/transform/job.py", "catalog/transform.yaml", "duration_ms"),
}


class ExperimentInput(StrictModel):
    name: str = Field(min_length=1, max_length=100)
    snapshot: str = Field(pattern=r"^events-v1-(tiny|small|standard)-[0-9]+-[0-9]+$")


class Experiment(ExperimentInput):
    benchmark: Builtin = "sessionize"


class Prediction(StrictModel):
    metric: Metric = "disk_spill_bytes"
    reduction_percent: int = Field(ge=1, le=100)


class Variant(StrictModel):
    changes: Settings
    hypothesis: str = Field(min_length=1, max_length=2000)
    prediction: Prediction
