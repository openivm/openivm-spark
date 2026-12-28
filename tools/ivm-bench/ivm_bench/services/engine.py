"""One ivm-bench workload per Docker engine: measuring, cleanup and rendering all hold the same lease."""

import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager

from ivm_bench.adapters.docker import Docker
from ivm_bench.adapters.github import GitHubApi
from ivm_bench.cli import log
from ivm_bench.domain.comparison import SOURCE_REPO, is_sha
from ivm_bench.domain.errors import BUSY, IvmBenchError

ENGINE_LEASE = "ivm-bench-engine-lease"
# Every container ivm-bench starts under the lease carries its kind: "harness" or "preview".
WORKLOAD = "org.openivm.ivm-bench.workload"
HARNESS = f"{WORKLOAD}=harness"
PREVIEW = f"{WORKLOAD}=preview"
# The paired harness labels every engine container and network it starts with its run ID.
RUN_LABEL = "org.ivm-bench.run-id"
# How often a caller that may wait for the lease tries it again.
LEASE_POLL_S = 10.0


CI_ATTEMPT = "org.openivm.ivm-bench.actions-attempt"
CONTROLLER = "org.openivm.ivm-bench.controller"
MEASURE_JOB = "Measure main and PR on Spark 4.1"
FINISHED = ("success", "failure", "cancelled", "timed_out")


def require_finished(api: GitHubApi, run: str, attempt: int) -> int:
    """Prove the exact measurement on this runner ended, not merely that a newer attempt exists."""
    runner = api.env.get("RUNNER_NAME")
    if not runner or not api.env.get("GITHUB_TOKEN") or (
        run == api.env.get("GITHUB_RUN_ID") and str(attempt) == api.env.get("GITHUB_RUN_ATTEMPT")
    ):
        raise IvmBenchError("Cannot verify a previous measurement on this runner", BUSY)

    path = f"actions/runs/{run}/attempts/{attempt}"
    try:
        jobs = api.get_all(f"{path}/jobs?per_page=100", "jobs")
        if not all(isinstance(job, dict) and isinstance(job.get("name"), str) for job in jobs):
            raise IvmBenchError("Invalid measurement job inventory", BUSY)
        matches = [job for job in jobs if job["name"] == MEASURE_JOB]
        if len(matches) != 1:
            raise IvmBenchError("Cannot identify the previous measurement job", BUSY)
        job = matches[0]
        if (type(job.get("id")) is not int or job["id"] <= 0
                or type(job.get("run_id")) is not int or job["run_id"] != int(run)
                or type(job.get("run_attempt")) is not int or job["run_attempt"] != attempt
                or job.get("runner_name") != runner or not is_sha(job.get("head_sha"))
                or job.get("status") != "completed" or job.get("conclusion") not in FINISHED):
            raise IvmBenchError("The previous measurement job may still be running", BUSY)

        # Delivery can still be winding down after Actions has released the measure runner.
        for remaining in range(9, -1, -1):
            info = api.get(path)
            if not (isinstance(info, dict) and type(info.get("id")) is int and info["id"] == int(run)
                    and type(info.get("run_attempt")) is int and info["run_attempt"] == attempt
                    and info.get("path") == ".github/workflows/ivm-bench.yaml" and info.get("event") == "pull_request"
                    and isinstance(info.get("repository"), dict) and info["repository"].get("full_name") == SOURCE_REPO
                    and isinstance(info.get("head_repository"), dict)
                    and info["head_repository"].get("full_name") == SOURCE_REPO
                    and info.get("head_sha") == job["head_sha"]):
                break
            if info.get("status") == "completed" and info.get("conclusion") in FINISHED:
                return job["id"]
            if info.get("status") != "in_progress" or not remaining:
                break
            time.sleep(10)
    except (IvmBenchError, OSError, ValueError) as error:
        if isinstance(error, IvmBenchError) and error.exit_code == BUSY:
            raise
        raise IvmBenchError(f"Cannot confirm the previous measurement {run}.{attempt} ended", BUSY) from error
    raise IvmBenchError(f"Previous measurement {run}.{attempt} is not proven complete", BUSY)


@contextmanager
def exclusive(docker: Docker, wait_s: float = 0.0, *, labels: tuple[str, ...] = (),
              on_contention: Callable[[str], None] | None = None) -> Iterator[None]:
    """Hold the engine's only ivm-bench lease; a busy caller touches nothing.

    A caller may wait up to `wait_s` for a busy lease to be released. Previews start only under the lease, so holding
    it proves any preview left behind belongs to a dead holder.
    """
    deadline = time.monotonic() + wait_s
    with ExitStack() as held:
        while True:
            try:
                held.enter_context(docker.lease(ENGINE_LEASE, labels=labels, on_contention=on_contention))
                break
            except IvmBenchError as error:
                if error.exit_code != BUSY or time.monotonic() >= deadline:
                    raise
                log(f"waiting for the ivm-bench command that holds {ENGINE_LEASE} to release it")
                time.sleep(LEASE_POLL_S)
        docker.discard("container", *docker.labelled("container", PREVIEW))
        yield


def require_idle(docker: Docker, labels: tuple[str, ...] = (HARNESS, RUN_LABEL)) -> None:
    """Refuse while a paired measurement still runs, including one that outlived its killed controller."""
    for label in labels:
        if docker.run("container", "ls", "--quiet", "--filter", f"label={label}"):
            raise IvmBenchError("A paired measurement is still running on this Docker engine", BUSY)