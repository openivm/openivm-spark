"""Where ivm-bench runs: the repository, its pins, the optional GitHub Actions context and run artifacts."""

import hashlib
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Any

from ivm_bench.adapters.git import Git
from ivm_bench.adapters.github import GitHubApi
from ivm_bench.domain.comparison import SOURCE_REPO, Comparison, Pin, Pins, is_digest, is_sha, parse_comparison_id
from ivm_bench.domain.documents import json_object, read_bounded, read_json_object, write_json
from ivm_bench.domain.errors import IvmBenchError, require

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class ActionsContext:
    """The trusted GitHub Actions environment of the current job."""

    run_id: str
    attempt: int
    event_name: str
    event: dict[str, Any]
    sha: str
    workspace: Path
    output_file: Path | None

    @classmethod
    def detect(cls, env: Mapping[str, str]) -> "ActionsContext | None":
        if env.get("GITHUB_ACTIONS") != "true":
            return None
        require(env.get("GITHUB_REPOSITORY") == SOURCE_REPO, f"ivm-bench only runs in {SOURCE_REPO} workflows")
        run_id, attempt = parse_comparison_id(f"{env.get('GITHUB_RUN_ID')}.{env.get('GITHUB_RUN_ATTEMPT')}")
        event = json_object(read_bounded(Path(env["GITHUB_EVENT_PATH"]), 4 << 20).decode("utf-8"))
        output = env.get("GITHUB_OUTPUT")
        return cls(run_id, attempt, env.get("GITHUB_EVENT_NAME", ""), event, env.get("GITHUB_SHA", ""),
                   Path(env["GITHUB_WORKSPACE"]), Path(output) if output else None)

    @property
    def pull_request(self) -> dict[str, Any]:
        pull = self.event.get("pull_request")
        require(self.event_name == "pull_request" and isinstance(pull, dict), "This step only runs for pull requests")
        require(pull["head"]["repo"]["full_name"] == SOURCE_REPO and pull["base"]["ref"] == "main",
                f"Only same-repository pull requests into {SOURCE_REPO} main are measured")
        return pull

    @property
    def expected_head(self) -> str:
        """The commit this job must have checked out: the PR head (never a merge commit), else the event SHA."""
        sha = self.pull_request["head"]["sha"] if self.event_name == "pull_request" else self.sha
        require(is_sha(sha), "The workflow event has no commit SHA")
        return sha

    def output(self, name: str, value: str) -> None:
        require(re.fullmatch(r"[A-Za-z0-9._:/\"-]+", value), f"Unsafe step output {name}")
        if self.output_file:
            with self.output_file.open("a", encoding="utf-8") as file:
                file.write(f"{name}={value}\n")


@dataclass(frozen=True)
class RunLayout:
    """Every artifact of one comparison lives under target/ivm-bench/runs/<comparison>/."""

    root: Path

    @property
    def comparison(self) -> Path:
        return self.root / "comparison.json"

    @property
    def measurement(self) -> Path:
        return self.root / "measurement"

    @property
    def manifest(self) -> Path:
        return self.measurement / "paired-manifest.json"

    @property
    def result(self) -> Path:
        return self.measurement / "paired-result.json"

    @property
    def report_dir(self) -> Path:
        return self.root / "report"

    @property
    def report(self) -> Path:
        return self.report_dir / "report.json"

    @property
    def comment(self) -> Path:
        return self.report_dir / "comment.md"

    @property
    def exports(self) -> Path:
        return self.root / "exports"

    def parquet(self, comparison: Comparison) -> Path:
        return self.measurement / comparison.parquet_name


class Workspace:
    """The openivm-spark checkout that hosts this CLI, plus everything derived from it."""

    def __init__(self, root: Path, env: Mapping[str, str]) -> None:
        self.root = root
        self.env = env
        self.target = root / "target" / "ivm-bench"
        self.actions = ActionsContext.detect(env)
        self.git = Git(root)

    @classmethod
    def discover(cls, env: Mapping[str, str] | None = None) -> "Workspace":
        root = PROJECT_ROOT.parents[1]
        require((root / "nx.json").is_file(), "ivm-bench must run from an openivm-spark checkout")
        return cls(root, os.environ if env is None else env)

    @cached_property
    def pins(self) -> Pins:
        return Pins.load(PROJECT_ROOT / "pins.json")

    @cached_property
    def tooling_sha(self) -> str:
        """This CLI's own commit; in Actions it must be the exact PR head the workflow resolved."""
        sha = self.git.head()
        if self.actions:
            require(sha == self.actions.expected_head,
                    "ivm-bench must run from the exact pull request head commit, not a merge or stale checkout")
        return sha

    def scale_factor(self, requested: int | None) -> int:
        """CI always measures the workflow's configured scale; locally the option or variable decides."""
        configured = self.env.get("IVM_BENCH_SCALE_FACTOR")
        if self.actions:
            require(configured and configured.isdigit() and requested in (None, int(configured)),
                    "CI measures exactly the workflow's IVM_BENCH_SCALE_FACTOR")
            return int(configured or 0)
        require(requested or configured is None or configured.isdigit(), "IVM_BENCH_SCALE_FACTOR must be 10 or 100")
        return requested or int(configured or 10)

    @property
    def work_dir(self) -> Path:
        """Mutable benchmark state; in CI beside the checkout so a fresh checkout never deletes it mid-run."""
        if self.actions:
            return self.actions.workspace.parent / "ivm-bench-work"
        return self.target / "work"

    def checkout(self, pin: Pin) -> Path:
        path = self.target / "checkouts" / f"{pin.name}-{pin.commit}"
        Git.checkout(pin, path)
        return path

    def github(self) -> GitHubApi:
        return GitHubApi(self.env)

    def ci(self, command: str) -> ActionsContext:
        require(self.actions, f"{command} only runs in the ivm-bench workflow")
        assert self.actions is not None
        return self.actions

    def layout(self, comparison_id: str) -> RunLayout:
        parse_comparison_id(comparison_id)
        return RunLayout(self.target / "runs" / comparison_id)

    def save_comparison(self, comparison: Comparison) -> RunLayout:
        layout = self.layout(comparison.id)
        write_json(layout.comparison, comparison.to_json())
        return layout

    def load_report(self, layout: RunLayout) -> dict[str, Any]:
        data = read_bounded(layout.report, 16 << 20)
        if self.actions:
            require(hashlib.sha256(data).hexdigest() == self.env.get("IVM_BENCH_REPORT_SHA256"),
                    "Missing or mismatched analysed report digest")
        return json_object(data.decode("utf-8"))

    def history_digest(self) -> str:
        digest = self.env.get("IVM_BENCH_HISTORY_SHA256", "")
        require(self.actions and is_digest(digest), "Expected the snapshot job's history SHA-256")
        return digest

    def load_comparison(self, comparison_id: str | None, main_sha: str | None = None) -> tuple[Comparison, RunLayout]:
        """Read comparison.json as data; in CI it must equal the identity rebuilt from trusted context."""
        cid = comparison_id or self.env.get("IVM_BENCH_COMPARISON")
        run_id, attempt = parse_comparison_id(cid)
        layout = self.layout(f"{run_id}.{attempt}")
        try:
            comparison = Comparison.from_json(read_json_object(layout.comparison, 64 << 10))
        except IvmBenchError as error:
            raise IvmBenchError(f"No valid comparison {cid} in {layout.root}: {error}") from None
        require(comparison.id == f"{run_id}.{attempt}", "comparison.json does not match the requested comparison")
        if self.actions:
            pull = self.actions.pull_request
            main = main_sha or self.env.get("IVM_BENCH_MAIN_SHA")
            require(is_sha(main), "CI stages need the resolved main SHA (--main or IVM_BENCH_MAIN_SHA)")
            require(run_id == self.actions.run_id and attempt <= self.actions.attempt,
                    "The comparison belongs to another workflow run")
            trusted = Comparison("github", run_id, attempt, self.scale_factor(None), main, self.actions.expected_head,
                                 self.pins.benchmark, self.pins.renderer, self.pins.renderer_image, self.tooling_sha,
                                 pull["number"])
            require(comparison == trusted, "comparison.json does not match this workflow's trusted context")
        else:
            require((comparison.benchmark, comparison.renderer, comparison.renderer_image)
                    == (self.pins.benchmark, self.pins.renderer, self.pins.renderer_image),
                    "Archived pins do not match this trusted checkout's pins.json; use an independently trusted "
                    "tooling checkout with matching pins, not a revision selected by the archive")
        return comparison, layout
