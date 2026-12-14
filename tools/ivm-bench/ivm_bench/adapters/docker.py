"""The Docker engine that hosts this devcontainer (or CI job container), used for sibling containers."""

import json
import os
import re
from pathlib import Path, PurePosixPath
from typing import Any

from ivm_bench.adapters import process
from ivm_bench.domain.errors import IvmBenchError, require

SOCKETS = ("/var/run/docker.sock", "/var/run/docker-host.sock")
CONTAINER_ID = re.compile(r"/containers/([0-9a-f]{64})/")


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

    def exists(self, kind: str, name: str) -> bool:
        argv = [*self.prefix, kind, "inspect", "--format", "{{.Id}}", name]
        return process.run(argv, capture=True, check=False, timeout=60).returncode == 0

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
