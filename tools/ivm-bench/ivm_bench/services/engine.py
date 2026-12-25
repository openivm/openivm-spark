"""One ivm-bench workload per Docker engine: measuring, cleanup and rendering all hold the same lease."""

import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager

from ivm_bench.adapters.docker import Docker
from ivm_bench.cli import log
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


@contextmanager
def exclusive(docker: Docker, wait_s: float = 0.0) -> Iterator[None]:
    """Hold the engine's only ivm-bench lease; a busy caller touches nothing.

    A caller may wait up to `wait_s` for a busy lease to be released. Previews start only under the lease, so holding
    it proves any preview left behind belongs to a dead holder.
    """
    deadline = time.monotonic() + wait_s
    with ExitStack() as held:
        while True:
            try:
                held.enter_context(docker.lease(ENGINE_LEASE))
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