"""The Docker engine that hosts this devcontainer (or CI job container), used for sibling containers."""

import json
import os
import re
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any

from ivm_bench.adapters import process
from ivm_bench.domain.errors import BUSY, IvmBenchError, require

SOCKETS = ("/var/run/docker.sock", "/var/run/docker-host.sock")
CONTAINER_ID = re.compile(r"/containers/([0-9a-f]{64})/")
LEASE_ID = "org.openivm.ivm-bench.lease-id"
HOLDER = f'{{{{index .Config.Labels "{LEASE_ID}"}}}}'


def absent(kind: str, name: str, stderr: str) -> bool:
    """Only the engine's own "does not exist" answer for this exact resource proves absence."""
    shown = re.escape(name) + (r"(?::latest)?" if kind == "image" else "")
    pattern = rf"^Error(?: response from daemon)?: (?:No such {kind}: {shown}|{kind} {shown} not found)\s*$"
    return re.search(pattern, stderr, re.MULTILINE | re.IGNORECASE) is not None


class Docker:
    def __init__(self) -> None:
        socket = next((path for path in SOCKETS if Path(path).exists()), None)
        require(socket, "No Docker socket; run ivm-bench inside the openivm-spark devcontainer")
        self.socket = Path(socket)
        # CI job containers run as the image user, which reaches a root-owned socket through sudo.
        self.prefix = ["docker"] if os.access(self.socket, os.W_OK) else ["sudo", "-n", "docker"]
        self._self: dict[str, Any] | None = None

    def run(self, *args: str, capture: bool = True, check: bool = True, timeout: float | None = 600) -> str:
        result = process.run([*self.prefix, *args], capture=capture, check=check, timeout=timeout)
        return (result.stdout or "").strip() if capture else ""

    def call(self, *args: str, timeout: float | None = None) -> int:
        return process.run([*self.prefix, *args], check=False, timeout=timeout).returncode

    @property
    def container(self) -> dict[str, Any]:
        """Only the mounts and image of the container this process runs in; never its environment."""
        if self._self is None:
            match = CONTAINER_ID.search(Path("/proc/self/mountinfo").read_text())
            require(match, "ivm-bench must run inside the openivm-spark devcontainer or a CI job container")
            ident = match[1]
            try:
                mounts = json.loads(self.run("inspect", "--format", "{{json .Mounts}}", ident))
            except json.JSONDecodeError:
                raise IvmBenchError("Cannot inspect this container's mounts") from None
            self._self = {"id": ident, "image": self.run("inspect", "--format", "{{.Image}}", ident),
                          "mounts": [m for m in mounts or [] if m.get("Type") == "bind"]}
        return self._self

    def host_path(self, path: Path) -> Path:
        """Translate a path inside this container to the engine host, through its bind mounts."""
        target = PurePosixPath(path.resolve())
        best = None
        for mount in self.container["mounts"]:
            destination = PurePosixPath(mount["Destination"])
            if target == destination or destination in target.parents:
                if best is None or len(destination.parts) > len(PurePosixPath(best["Destination"]).parts):
                    best = mount
        require(best, f"{path} is not on a bind mount, so sibling containers cannot see it")
        return Path(best["Source"]) / target.relative_to(best["Destination"])

    def host_socket(self) -> str:
        for mount in self.container["mounts"]:
            if mount["Destination"] in SOCKETS:
                return mount["Source"]
        raise IvmBenchError("This container's Docker socket is not a bind mount")

    def socket_gid(self) -> int:
        return self.socket.stat().st_gid

    def discard(self, kind: str, *names: str) -> None:
        """Remove containers, networks or images; already-absent ones count as removed, any survivor is an error."""
        if not names:
            return
        command = {"container": ("rm", "--force"), "network": ("network", "rm"), "image": ("rmi",)}[kind]
        process.run([*self.prefix, *command, *names], capture=True, check=False, timeout=600)
        survivors = [name for name in names if self.exists(kind, name)]
        require(not survivors, f"Could not remove {kind} {', '.join(survivors)}")

    def stop_and_remove(self, *ids: str) -> None:
        """Give a proven orphan a chance to clean up. An --rm container can disappear during stop."""
        if ids:
            self.run("container", "stop", "--time", "10", *ids, check=False, timeout=60)
            self.discard("container", *ids)

    def inspect(self, kind: str, name: str, template: str) -> str | None:
        """The formatted inspection, or None only when Docker says the resource does not exist."""
        result = process.run([*self.prefix, kind, "inspect", "--format", template, name],
                             capture=True, check=False, timeout=60)
        if result.returncode == 0:
            return (result.stdout or "").strip()
        if absent(kind, name, result.stderr or ""):
            return None
        raise IvmBenchError(f"Cannot tell whether {kind} {name} exists (docker exit code {result.returncode})")

    def exists(self, kind: str, name: str) -> bool:
        return self.inspect(kind, name, "{{.Id}}") is not None

    def label(self, container: str, key: str) -> str | None:
        """A container's label value ("" when unset), or None when the container does not exist."""
        return self.inspect("container", container, f'{{{{index .Config.Labels "{key}"}}}}')

    @contextmanager
    def lease(self, name: str, *, labels: tuple[str, ...] = (),
              on_contention: Callable[[str], None] | None = None) -> Iterator[None]:
        """Hold `name` on this engine while this process lives; Docker keeps container names unique.

        The holder container echoes nothing and exits when its stdin, open only in this process, closes, so a
        killed process normally releases the lease. A running holder needs independent proof of abandonment.
        Release touches only the container carrying this lease's random ID, never whatever now holds the name.
        """
        lease_id = uuid.uuid4().hex
        holder = self._hold(name, lease_id, labels, on_contention)
        try:
            yield
        finally:
            self._release(holder, lease_id)

    def _hold(self, name: str, lease_id: str, labels: tuple[str, ...],
              on_contention: Callable[[str], None] | None) -> "subprocess.Popen[bytes]":
        argv = [*self.prefix, "run", "--rm", "--interactive", "--name", name, "--network", "none",
                "--log-driver", "none", "--label", f"{LEASE_ID}={lease_id}",
                *[arg for label in labels for arg in ("--label", label)],
                "--entrypoint", "cat", self.container["image"]]
        for _ in range(3):
            holder = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL)
            try:
                if self._started(holder, name, lease_id):
                    return holder
            except BaseException:
                self._release(holder, lease_id)
                raise
            self._release(holder, lease_id)
            held = self.inspect("container", name, "{{.Id}} {{.State.Status}} " + HOLDER)
            if held is not None:
                if not re.fullmatch(r"[0-9a-f]{64} [a-z]+ [0-9a-f]{32}", held):
                    raise IvmBenchError(f"Cannot verify the holder of {name} on this Docker engine", BUSY)
                ident, status, _ = held.split(" ")
                if status in ("exited", "dead", "removing"):
                    self.discard("container", ident)
                elif on_contention is not None:
                    on_contention(ident)
                else:
                    raise IvmBenchError(f"Another ivm-bench command holds {name} on this Docker engine", BUSY)
        raise IvmBenchError(f"Could not take the {name} lease on this Docker engine", BUSY)

    def _started(self, holder: "subprocess.Popen[bytes]", name: str, lease_id: str) -> bool:
        """True once our holder runs under `name`; False if it exited, which means the name was taken."""
        deadline = time.monotonic() + 120
        while holder.poll() is None:
            if self.inspect("container", name, HOLDER + " {{.State.Running}}") == f"{lease_id} true":
                return True
            require(time.monotonic() < deadline, f"Could not take the {name} lease on this Docker engine within 120 s")
            time.sleep(0.2)
        return False

    def _release(self, holder: "subprocess.Popen[bytes]", lease_id: str) -> None:
        assert holder.stdin is not None
        holder.stdin.close()
        try:
            holder.wait(timeout=120)
        except subprocess.TimeoutExpired:
            holder.kill()
            holder.wait(timeout=60)
        self.discard("container", *self.labelled("container", f"{LEASE_ID}={lease_id}"))

    def labelled(self, kind: str, label: str) -> list[str]:
        listing = self.run(kind, "ls", "--all", "--quiet", "--filter", f"label={label}") if kind == "container" \
            else self.run(kind, "ls", "--quiet", "--filter", f"label={label}")
        return listing.split()

    def root_remove(self, path: Path) -> None:
        """Delete root-owned benchmark state through a throwaway root container from this same image."""
        host = self.host_path(path.parent)
        self.run("run", "--rm", "--network", "none", "--user", "0", "--entrypoint", "rm",
                 "--volume", f"{host}:/parent", self.container["image"], "-rf", "--", f"/parent/{path.name}",
                 capture=False, timeout=1800)
