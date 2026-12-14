"""One ivm-bench workload per Docker engine: measuring, cleanup and rendering all hold the same lease."""

from collections.abc import Iterator
from contextlib import contextmanager

from ivm_bench.adapters.docker import Docker
from ivm_bench.domain.errors import BUSY, IvmBenchError

ENGINE_LEASE = "ivm-bench-engine-lease"
# Every container ivm-bench starts under the lease carries its kind: "harness" or "preview".
WORKLOAD = "org.openivm.ivm-bench.workload"
HARNESS = f"{WORKLOAD}=harness"
PREVIEW = f"{WORKLOAD}=preview"
# The paired harness labels every engine container and network it starts with its run ID.
RUN_LABEL = "org.ivm-bench.run-id"


@contextmanager
def exclusive(docker: Docker) -> Iterator[None]:
    """Hold the engine's only ivm-bench lease; a busy caller touches nothing.

    Previews start only under the lease, so holding it proves any preview left behind belongs to a dead holder.
    """
    with docker.lease(ENGINE_LEASE):
        docker.discard("container", *docker.labelled("container", PREVIEW))
        yield


def require_idle(docker: Docker, labels: tuple[str, ...] = (HARNESS, RUN_LABEL)) -> None:
    """Refuse while a paired measurement still runs, including one that outlived its killed controller."""
    for label in labels:
        if docker.run("container", "ls", "--quiet", "--filter", f"label={label}"):
            raise IvmBenchError("A paired measurement is still running on this Docker engine", BUSY)