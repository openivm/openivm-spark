"""The identity of one paired measurement: what was compared, at which scale, with which tools."""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ivm_bench.domain.documents import read_json_object
from ivm_bench.domain.errors import IvmBenchError, require

SOURCE_REPO = "openivm/openivm-spark"
ROLES = ("main", "pr")
# The benchmark site only renders these two published scales.
SCALE_FACTORS = (10, 100)
# dbt builds one model at a time, so no model's timing includes contention from concurrent models.
DBT_THREADS = 1
# The harness runs only these batches: B1 builds every model in full and B2 refreshes them incrementally.
BATCHES = (1, 2)
SCHEMA = "openivm-spark.ivm-bench.comparison/1"

SHA = re.compile(r"[0-9a-f]{40}")
RUN_ID = re.compile(r"[1-9][0-9]{0,19}")
REPOSITORY = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
IMAGE = re.compile(r"[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}")
COMPARISON_ID = re.compile(r"([1-9][0-9]{0,19})\.([1-9][0-9]{0,3})")


def is_sha(value: object) -> bool:
    return isinstance(value, str) and SHA.fullmatch(value) is not None


def is_digest(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def parse_comparison_id(value: str | None) -> tuple[str, int]:
    match = COMPARISON_ID.fullmatch(value or "")
    require(match, "Expected a comparison ID <run>.<attempt> (--comparison or IVM_BENCH_COMPARISON)")
    return match[1], int(match[2])


@dataclass(frozen=True)
class Pin:
    repository: str
    commit: str

    def __post_init__(self) -> None:
        require(isinstance(self.repository, str) and REPOSITORY.fullmatch(self.repository)
                and is_sha(self.commit), "Invalid repository pin")

    @property
    def url(self) -> str:
        return f"https://github.com/{self.repository}"

    @property
    def name(self) -> str:
        return self.repository.partition("/")[2]

    def to_json(self) -> dict[str, str]:
        return {"repository": self.repository, "commit": self.commit}

    @classmethod
    def from_json(cls, data: Any) -> "Pin":
        require(isinstance(data, dict) and set(data) == {"repository", "commit"}, "Invalid repository pin")
        return cls(data["repository"], data["commit"])


@dataclass(frozen=True)
class Pins:
    """Immutable benchmark harness, website renderer and browser image used by every run."""

    benchmark: Pin
    renderer: Pin
    renderer_image: str

    @classmethod
    def load(cls, path: Path) -> "Pins":
        data = read_json_object(path, 64 << 10)
        require(set(data) == {"benchmark", "renderer", "renderer_image"}
                and isinstance(data["renderer_image"], str) and IMAGE.fullmatch(data["renderer_image"]),
                "pins.json needs benchmark, renderer and a digest-pinned renderer_image")
        pins = cls(Pin.from_json(data["benchmark"]), Pin.from_json(data["renderer"]), data["renderer_image"])
        require((pins.benchmark.repository, pins.renderer.repository) == ("openivm/ivm-bench", "openivm/openivm-site"),
                "pins.json must pin openivm/ivm-bench and openivm/openivm-site")
        return pins


@dataclass(frozen=True)
class Comparison:
    """main versus PR head, measured once each in one workflow attempt (or one local run)."""

    origin: str
    run_id: str
    attempt: int
    scale_factor: int
    main_sha: str
    head_sha: str
    benchmark: Pin
    renderer: Pin
    # Re-rendering a saved comparison reuses its own browser image even after pins.json moves on.
    renderer_image: str
    tooling_sha: str
    pr_number: int | None = None

    def __post_init__(self) -> None:
        require(self.origin in ("github", "local"), "Comparison origin must be github or local")
        require(isinstance(self.run_id, str) and RUN_ID.fullmatch(self.run_id)
                and type(self.attempt) is int and 1 <= self.attempt <= 1000, "Invalid run ID or attempt")
        require(type(self.scale_factor) is int and self.scale_factor in SCALE_FACTORS,
                "Scale factor must be 10 or 100, the scales the benchmark site renders")
        require(all(is_sha(sha) for sha in (self.main_sha, self.head_sha, self.tooling_sha)),
                "Expected full lowercase main, head and tooling SHAs")
        require(isinstance(self.renderer_image, str) and IMAGE.fullmatch(self.renderer_image),
                "Expected a digest-pinned renderer image")
        require((self.origin == "github") == (type(self.pr_number) is int and self.pr_number > 0),
                "GitHub comparisons (and only those) belong to a pull request")

    @property
    def id(self) -> str:
        return f"{self.run_id}.{self.attempt}"

    @property
    def workload(self) -> str:
        return f"tpc-di/standard/sf{self.scale_factor}"

    @property
    def parquet_name(self) -> str:
        return f"{self.head_sha}.parquet"

    @property
    def history_name(self) -> str:
        return f"{self.head_sha}.{self.id}.history.json"

    def sha(self, role: str) -> str:
        return {"main": self.main_sha, "pr": self.head_sha}[role]

    def execution_id(self, role: str) -> str:
        return f"{self.id}.{role}"

    def image_name(self, role: str) -> str:
        return f"{self.head_sha}.{self.run_id}.{self.attempt}.{role}.png"

    def to_json(self) -> dict[str, Any]:
        return {
            "schema": SCHEMA, "comparison_id": self.id, "origin": self.origin, "run_id": self.run_id,
            "attempt": self.attempt, "scale_factor": self.scale_factor, "main_sha": self.main_sha,
            "head_sha": self.head_sha, "benchmark": self.benchmark.to_json(), "renderer": self.renderer.to_json(),
            "renderer_image": self.renderer_image, "tooling_sha": self.tooling_sha, "pr_number": self.pr_number,
        }

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> "Comparison":
        fields = ("origin", "run_id", "attempt", "scale_factor", "main_sha", "head_sha", "renderer_image",
                  "tooling_sha", "pr_number")
        require(set(data) == {"schema", "comparison_id", "benchmark", "renderer", *fields}
                and data["schema"] == SCHEMA, "Unrecognised comparison document")
        try:
            comparison = cls(benchmark=Pin.from_json(data["benchmark"]), renderer=Pin.from_json(data["renderer"]),
                             **{key: data[key] for key in fields})
        except TypeError:
            raise IvmBenchError("Invalid comparison document") from None
        require(comparison.id == data["comparison_id"], "Comparison ID does not match its run and attempt")
        return comparison
