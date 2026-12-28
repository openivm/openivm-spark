"""Resolve the exact revisions, measure main then the pull request once, and release the machine."""

import argparse
import time
from functools import partial

from ivm_bench.adapters.docker import Docker
from ivm_bench.adapters.github import GitHubApi
from ivm_bench.cli import CommandRegistry, comparison_option, log, main_option, scale_option
from ivm_bench.context import RunLayout, Workspace
from ivm_bench.domain.comparison import SOURCE_REPO, Comparison, is_sha, parse_comparison_id
from ivm_bench.domain.errors import BUSY, IvmBenchError, require
from ivm_bench.services import engine
from ivm_bench.services.delivery import CommentDelivery
from ivm_bench.services.harness import PairedHarness, RunMetadata

# How long CI cleanup waits for a cancelled job's controller to finish its own cleanup and release the engine.
CLEANUP_WAIT_S = 1800.0


def require_current(workspace: Workspace) -> None:
    """In CI, refuse to act for a closed pull request, a superseded head, or a superseded attempt."""
    if workspace.actions:
        CommentDelivery.of(workspace.github(), workspace.actions).require_current()


def attempt_finished(api: GitHubApi, run_id: str, attempt: int) -> bool:
    """Whether GitHub reports this repository's workflow run attempt completed, whatever its conclusion."""
    shown = api.get(f"actions/runs/{run_id}/attempts/{attempt}")
    require(isinstance(shown, dict) and str(shown.get("id")) == run_id and shown.get("run_attempt") == attempt,
            f"GitHub did not return run {run_id} attempt {attempt}")
    return shown.get("status") == "completed"


def resolve_main(workspace: Workspace, requested: str | None) -> str:
    """main is resolved exactly once per comparison; later stages receive the SHA, never the branch."""
    main = requested or workspace.env.get("IVM_BENCH_MAIN_SHA")
    if main:
        require(is_sha(main), "--main must be a full commit SHA")
        return main
    return workspace.git.remote_branch(f"https://github.com/{SOURCE_REPO}.git", "main")


def verify_revisions(workspace: Workspace, main: str, head: str) -> None:
    api = workspace.github()
    for sha in (main, head):
        api.require_commit(sha)
    for pin in (workspace.pins.benchmark, workspace.pins.renderer):
        api.require_pin(pin)


def plan(workspace: Workspace, main_sha: str | None, scale_factor: int | None) -> Comparison:
    """The comparison identity: trusted Actions context in CI, the pushed local checkout otherwise."""
    pins, tooling = workspace.pins, workspace.tooling_sha
    scale = workspace.scale_factor(scale_factor)
    actions = workspace.actions
    if actions:
        main = workspace.env.get("IVM_BENCH_MAIN_SHA")
        require(is_sha(main) and main_sha in (None, main), "CI measures the main SHA its resolve stage pinned")
        assert main is not None
        return Comparison("github", actions.run_id, actions.attempt, scale, main, actions.expected_head,
                          pins.benchmark, pins.renderer, pins.renderer_image, tooling, actions.pull_request["number"])
    require(workspace.git.is_clean(), "Commit and push your changes first: the harness builds the pushed commit")
    main = resolve_main(workspace, main_sha)
    verify_revisions(workspace, main, tooling)
    return Comparison("local", str(int(time.time())), 1, scale, main, tooling, pins.benchmark, pins.renderer,
                      pins.renderer_image, tooling)


def metadata(workspace: Workspace) -> RunMetadata:
    if not workspace.actions:
        return RunMetadata.local()
    env, pull = workspace.env, workspace.actions.pull_request
    return RunMetadata(runner=env.get("RUNNER_NAME", ""), labels=env.get("IVM_BENCH_RUNNER_LABELS", ""),
                       job_url=env.get("IVM_BENCH_JOB_URL", ""), pr_title=pull["title"],
                       pr_branch=pull["head"]["ref"], runner_os=env.get("RUNNER_OS", ""),
                       runner_arch=env.get("RUNNER_ARCH", ""))


def measure(workspace: Workspace, comparison: Comparison) -> RunLayout:
    """One paired measurement; the machine is released whether it succeeds, fails or is cancelled."""
    docker = Docker()
    harness = PairedHarness(docker, workspace.work_dir)
    # In CI, a harness whose job already finished is stopped rather than blocking this engine until it ends.
    api = workspace.github() if workspace.actions else None
    finished = partial(attempt_finished, api) if api else None
    with engine.exclusive(docker, labels=harness.lease_labels(comparison.id) if api else (),
                          on_contention=partial(harness.release_orphan, api) if api else None):
        harness.admit(finished)
        layout = workspace.save_comparison(comparison)
        if workspace.actions:
            workspace.actions.output("comparison", comparison.id)
        try:
            # In CI a measurement, re-runs included, stops once its PR is closed, drafted, retargeted or superseded.
            still_current = partial(require_current, workspace) if workspace.actions else None
            harness.measure(comparison, metadata(workspace), layout, still_current)
        except BaseException:
            try:
                harness.cleanup(comparison.id)
            except IvmBenchError as error:
                log(f"cleanup after the failed measurement also failed: {error}")
            raise
        harness.cleanup(comparison.id)
    return layout


class Resolve:
    name = "resolve"
    help = "resolve main once and verify every pinned revision exists"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        main_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        head = workspace.tooling_sha
        if workspace.actions:
            require(args.main is None, "CI always resolves main from the repository")
            require_current(workspace)
            main = resolve_main(workspace, None)
        else:
            main = resolve_main(workspace, args.main)
        verify_revisions(workspace, main, head)
        log(f"main {main}, head {head}, benchmark {workspace.pins.benchmark.commit}, "
            f"renderer {workspace.pins.renderer.commit}")
        if workspace.actions:
            workspace.actions.output("main", main)
        return 0


class Measure:
    name = "measure"
    help = "build both revisions, warm up, then measure main and the head once each on this machine"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        main_option(parser)
        scale_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        # "Re-run failed jobs" skips resolve, so measuring re-checks the live PR before it starts the harness.
        require_current(workspace)
        layout = measure(workspace, plan(workspace, args.main, args.scale_factor))
        log(f"measurement saved in {layout.measurement}")
        return 0


class Cleanup:
    name = "cleanup"
    help = "release a comparison's containers, networks, volumes and mutable state (idempotent)"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        cid = args.comparison or workspace.env.get("IVM_BENCH_COMPARISON")
        if not cid and workspace.actions:
            cid = f"{workspace.actions.run_id}.{workspace.actions.attempt}"
        run_id, attempt = parse_comparison_id(cid)
        docker = Docker()
        harness = PairedHarness(docker, workspace.work_dir)
        if workspace.actions:
            # This job's measure step has ended, so a harness it started outlived a cancelled controller.
            if (workspace.env.get("GITHUB_JOB") != "measure"
                    or (run_id, attempt) != (workspace.actions.run_id, workspace.actions.attempt)):
                raise IvmBenchError("Only the owning measurement job can release this attempt", BUSY)
            harness.require_owner(cid)
            harness.stop(cid)
        # A cancelled controller keeps the engine until its own cleanup ends; CI waits for it rather than fail.
        with engine.exclusive(docker, CLEANUP_WAIT_S if workspace.actions else 0.0):
            # Any other live harness belongs to a controller that may still run: leave it alone.
            engine.require_idle(docker, (engine.HARNESS,))
            if workspace.actions:
                harness.require_owner(cid)
            harness.cleanup(cid)
        log(f"released {run_id}.{attempt}")
        return 0


def register(registry: CommandRegistry) -> None:
    registry.register(Resolve()).register(Measure()).register(Cleanup())
