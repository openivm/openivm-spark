"""Drive ivm-bench's paired harness in a sibling container on this machine's Docker engine."""

import fcntl
import json
import os
import re
import shutil
import signal
import socket
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from types import FrameType
from typing import Any

from ivm_bench.adapters.docker import Docker
from ivm_bench.adapters.git import SAFE, Git
from ivm_bench.cli import log
from ivm_bench.context import RunLayout
from ivm_bench.domain.comparison import BATCHES, DBT_THREADS, SOURCE_REPO, Comparison
from ivm_bench.domain.documents import file_sha256, json_object, read_bounded, read_json_object
from ivm_bench.domain.errors import BUSY, Ineligible, IvmBenchError, require
from ivm_bench.services.engine import HARNESS as HARNESS_WORKLOAD
from ivm_bench.services.engine import RUN_LABEL, require_idle

HARNESS = "src/.scripts/paired-benchmark.sh"
STAGES = {"build", "inputs", "warmup", "main", "pr", "verify", "convert"}
OWNED_IMAGE = r"spark-openivm-build-[a-z0-9-]+:[a-z0-9._-]+"
# The checkout that started a harness container; cleanup removes only its own.
OWNER = "org.openivm.ivm-bench.owner"
# How often a CI measurement re-checks that its PR is still current.
LIVENESS_S = 120.0
# How long a stopped harness may take to exit before it is killed.
STOP_GRACE_S = 60.0


@dataclass(frozen=True)
class RunMetadata:
    """Descriptive provenance the harness records but never uses to decide anything."""

    runner: str
    labels: str = ""
    job_url: str = ""
    pr_title: str = ""
    pr_branch: str = ""
    runner_os: str = ""
    runner_arch: str = ""

    @classmethod
    def local(cls) -> "RunMetadata":
        return cls(runner=f"local-{socket.gethostname()}")


class PairedHarness:
    def __init__(self, docker: Docker, work: Path) -> None:
        self.docker = docker
        self.work = work
        self.bench = work / "bench"

    @staticmethod
    def container_name(comparison_id: str) -> str:
        return f"ivm-bench-harness-{comparison_id.replace('.', '-')}"

    @property
    def owner(self) -> str:
        """This checkout's identity on the engine host: its work directory's host path."""
        return str(self.docker.host_path(self.work))

    def _dead_run(self) -> str:
        """This workspace's last paired run once nothing holds its lock, or "" when it recorded none."""
        mount = self.bench / "mount"
        lock = mount / "paired" / ".lock"
        if lock.is_file():
            with lock.open("rb") as handle:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise IvmBenchError("A live paired benchmark still holds this machine's workspace", BUSY) from None
        marker = mount / ".paired-owner"
        run = str(read_json_object(marker, 64 << 10).get("ivm_bench_run_id", "")) if marker.is_file() else ""
        return run if re.fullmatch(r"[0-9a-f]{32}", run) else ""

    def reclaim(self) -> None:
        """Remove what an earlier, never-cleaned attempt left on this machine, unless one is still live.

        Ownership marker and inventory stay in place until every owned container, network and image is gone.
        """
        mount = self.bench / "mount"
        run = self._dead_run()
        if run:
            label = f"{RUN_LABEL}={run}"
            self.docker.discard("container", *self.docker.labelled("container", label))
            self.docker.discard("network", *self.docker.labelled("network", label))
        if (mount / ".paired-owner").is_file():
            images = set()
            for owned in (mount / "paired").glob("*/work/owned-images.txt"):
                images.update(line for line in owned.read_text().split() if re.fullmatch(OWNED_IMAGE, line))
            self.docker.discard("image", *sorted(images))
        if self.work.exists():
            self.docker.root_remove(self.work)
        self.work.mkdir(parents=True)

    def _sibling(self, name: str, command: str, env: dict[str, str]) -> int:
        host_work = self.docker.host_path(self.work)
        home = self.work / "home"
        home.mkdir(exist_ok=True)
        environment = {"HOME": str(host_work / "home"), **SAFE, **env}
        argv = ["run", "--rm", "--init", "--name", name, "--network", "host",
                "--label", HARNESS_WORKLOAD, "--label", f"{OWNER}={self.owner}",
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--group-add", str(self.docker.socket_gid()),
                "--volume", f"{self.docker.host_socket()}:/var/run/docker.sock",
                "--volume", f"{host_work}:{host_work}", "--workdir", str(host_work / "bench"),
                *[arg for key, value in environment.items() for arg in ("--env", f"{key}={value}")],
                "--entrypoint", "bash", self.docker.container["image"], HARNESS, command]
        return self.docker.call(*argv)

    @contextmanager
    def _forward_termination(self, name: str) -> Iterator[None]:
        def stop(signum: int, _: FrameType | None) -> None:
            self._signal(name, "TERM")
            raise KeyboardInterrupt if signum == signal.SIGINT else IvmBenchError("Measurement cancelled", 143)

        previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
        try:
            yield
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)

    def _signal(self, name: str, sig: str) -> None:
        with suppress(IvmBenchError):
            self.docker.call("kill", "--signal", sig, name, timeout=60)

    def _halt(self, name: str, exited: threading.Event) -> None:
        """TERM the harness, then KILL it after each grace period it outlives, until its `docker run --rm` returns."""
        self._signal(name, "TERM")
        while not exited.wait(STOP_GRACE_S):
            log(f"the harness outlived its {STOP_GRACE_S:.0f} s grace period; killing it")
            self._signal(name, "KILL")

    @contextmanager
    def _watchdog(self, name: str, still_current: Callable[[], None] | None) -> Iterator[None]:
        """Stop the harness once its PR is definitively no longer current; a failed check never stops it."""
        if still_current is None:
            yield
            return
        done, guard = threading.Event(), threading.Lock()
        reasons: list[str] = []

        def watch() -> None:
            while not done.wait(LIVENESS_S):
                try:
                    still_current()
                except Ineligible as error:
                    with guard:
                        if done.is_set():
                            return
                        reasons.append(str(error))
                    log(f"stopping the measurement: {error}")
                    self._halt(name, done)
                    return
                except Exception as error:  # noqa: BLE001 - only a definitive answer may stop a measurement
                    if not done.is_set():
                        detail = str(error) if isinstance(error, IvmBenchError) else type(error).__name__
                        log(f"liveness check failed; the measurement continues: {detail}")

        thread = threading.Thread(target=watch, name="ivm-bench-liveness", daemon=True)
        thread.start()
        try:
            yield
        finally:
            with guard:
                done.set()
            thread.join(timeout=10)
        if reasons:
            raise Ineligible(f"Measurement stopped: superseded or no longer eligible ({reasons[0]})")

    def admit(self) -> None:
        """Refuse, before anything is written or removed, while any measurement on this engine may be live.

        A live harness or another workspace's running benchmark refuses; this workspace's own dead run is reclaimed.
        Admission is what entitles the caller to clean up afterwards: a busy caller owns nothing on the engine.
        """
        require_idle(self.docker, (HARNESS_WORKLOAD,))
        own = self._dead_run()
        running = self.docker.run("container", "ls", "--filter", f"label={RUN_LABEL}",
                                  "--format", f'{{{{.Label "{RUN_LABEL}"}}}}').split()
        if any(run != own for run in running):
            raise IvmBenchError("Another paired measurement is still running on this Docker engine", BUSY)
        self.reclaim()

    def measure(self, comparison: Comparison, metadata: RunMetadata, layout: RunLayout,
                still_current: Callable[[], None] | None = None) -> None:
        """Build both revisions, warm up, measure main then PR once, and keep the verified outputs; admit() first."""
        Git.checkout(comparison.benchmark, self.bench)
        output = self.work / "output" / comparison.id
        output.mkdir(parents=True)
        host_output = self.docker.host_path(output)
        env = {
            "PAIRED_MAIN_SHA": comparison.main_sha, "PAIRED_PR_SHA": comparison.head_sha,
            "PAIRED_RUN_ID": comparison.run_id, "PAIRED_RUN_ATTEMPT": str(comparison.attempt),
            "PAIRED_SCALE_FACTOR": str(comparison.scale_factor), "PAIRED_RENDERER_SHA": comparison.renderer.commit,
            "PAIRED_OUTPUT_DIR": str(host_output), "PAIRED_SOURCE_REPO": SOURCE_REPO,
            "PAIRED_BENCHMARK_REPO": comparison.benchmark.repository, "PAIRED_WORKFLOW_NAME": "ivm-bench",
            "PAIRED_WORKFLOW_JOB": "measure", "PAIRED_PR_NUMBER": str(comparison.pr_number or ""),
            "PAIRED_PR_TITLE": metadata.pr_title, "PAIRED_PR_BRANCH": metadata.pr_branch,
            "PAIRED_JOB_URL": metadata.job_url, "PAIRED_RUNNER_LABELS": metadata.labels,
            "RUNNER_NAME": metadata.runner, "RUNNER_OS": metadata.runner_os, "RUNNER_ARCH": metadata.runner_arch,
            "DBT_THREADS": str(DBT_THREADS), "PAIRED_BATCHES": ",".join(map(str, BATCHES)),
        }
        name = self.container_name(comparison.id)
        log(f"measuring {comparison.workload}: main {comparison.main_sha[:12]} then PR {comparison.head_sha[:12]}")
        with self._forward_termination(name), self._watchdog(name, still_current):
            code = self._sibling(name, "run", {k: v for k, v in env.items() if v})
        layout.measurement.mkdir(parents=True, exist_ok=True)
        result_path = output / "paired-result.json"
        if code:
            raise IvmBenchError(self._failure(code, self._keep_result(result_path, layout.result), comparison), code)
        self._accept(output, comparison, layout)

    @staticmethod
    def _keep_result(source: Path, target: Path) -> dict[str, Any] | None:
        """Keep a failed attempt's result for diagnosis only when it is a small, regular JSON object file."""
        try:
            data = read_bounded(source, 64 << 10)
            result = json_object(data.decode("utf-8"))
        except (IvmBenchError, UnicodeDecodeError):
            return None
        target.write_bytes(data)
        return result

    @staticmethod
    def _failure(code: int, result: dict[str, Any] | None, comparison: Comparison) -> str:
        if code == BUSY:
            return "Another paired benchmark is running on this machine"
        if result is None:
            return f"Paired benchmark failed with exit code {code} before recording a result"
        stage = result.get("failure_stage")
        if result.get("comparison_id") == comparison.id and stage in STAGES:
            return f"Paired benchmark {result.get('status')} at stage {stage} (exit code {code})"
        return f"Paired benchmark failed with exit code {code}"

    @staticmethod
    def _accept(output: Path, comparison: Comparison, layout: RunLayout) -> None:
        names = {comparison.parquet_name, "paired-manifest.json", "paired-result.json"}
        require(all((output / name).is_file() and not (output / name).is_symlink() for name in names),
                "The paired harness did not write its Parquet, manifest and result")
        result = read_json_object(output / "paired-result.json", 64 << 10)
        require((result.get("schema"), result.get("status"), result.get("failure_stage"), result.get("comparison_id"))
                == ("ivmbench.paired-result/1", "completed", None, comparison.id), "Paired result is not a completion")
        manifest = read_json_object(output / "paired-manifest.json")
        digest, size = file_sha256(output / comparison.parquet_name)
        require((manifest.get("schema"), manifest.get("comparison_id"), manifest.get("benchmark_commit_sha"),
                 manifest.get("parquet"), manifest.get("parquet_sha256"), manifest.get("parquet_bytes"))
                == ("ivmbench.paired-manifest/1", comparison.id, comparison.benchmark.commit,
                    comparison.parquet_name, f"sha256:{digest}", size) and size > 0,
                "Paired manifest does not describe the Parquet the harness wrote")
        for name in names:
            shutil.copyfile(output / name, layout.measurement / name)
        log(f"measured: {layout.parquet(comparison)} ({size} bytes, {json.dumps(result.get('status'))})")

    def cleanup(self, comparison_id: str) -> None:
        """Release this attempt's containers, networks, volumes and mutable state; idempotent.

        A harness container is removed only when its label proves this checkout started it.
        """
        run_id, _, attempt = comparison_id.partition(".")
        name = self.container_name(comparison_id)
        if self.docker.label(name, OWNER) == self.owner:
            self.docker.discard("container", name)
        if (self.bench / HARNESS).is_file():
            code = self._sibling(f"{name}-cleanup", "cleanup", {"PAIRED_RUN_ID": run_id, "PAIRED_RUN_ATTEMPT": attempt})
            require(code == 0, f"Paired harness cleanup failed with exit code {code}")
        self.reclaim()
