"""Offline checks that a cancelled measurement's harness cannot hold the engine, and that only it is stopped."""

import json
import shutil
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from ivm_bench.commands import measurement
from ivm_bench.domain.comparison import SOURCE_REPO
from ivm_bench.domain.errors import BUSY, IvmBenchError
from ivm_bench.services import engine
from ivm_bench.services.harness import OWNER, PairedHarness

WORK = "/home/runner/_work/openivm-spark/ivm-bench-work"


def container(run: str, attempt: int, *, name: str | None = None, work: str = WORK, env: list[str] | None = None,
              owner: str = "/home/runner/_work/openivm-spark/elsewhere") -> dict:
    return {"Id": f"id-{run}-{attempt}", "Name": "/" + (name or f"ivm-bench-harness-{run}-{attempt}"),
            "State": {"Running": True},
            "Config": {"WorkingDir": f"{work}/bench",
                       "Env": [f"PAIRED_RUN_ID={run}", f"PAIRED_RUN_ATTEMPT={attempt}"] if env is None else env,
                       "Labels": {engine.WORKLOAD: "harness", OWNER: owner}}}


class FakeDocker:
    """The Docker calls admission and cleanup make, over containers held in memory; a signalled harness exits."""

    def __init__(self, *containers: dict) -> None:
        self.containers = {item["Id"]: item for item in containers}
        self.signals: list[tuple[str, str]] = []

    def find(self, ref: str) -> dict | None:
        return self.containers.get(ref) or next((c for c in self.containers.values() if c["Name"] == f"/{ref}"), None)

    def run(self, *args: str, **_: object) -> str:
        assert args[:2] == ("container", "ls"), args
        key, _, value = args[args.index("--filter") + 1].removeprefix("label=").partition("=")
        running = [c for c in self.containers.values() if c["State"]["Running"] and key in c["Config"]["Labels"]
                   and value in ("", c["Config"]["Labels"][key])]
        return "\n".join(c["Config"]["Labels"][key] if "--format" in args else c["Id"] for c in running)

    def call(self, *args: str, **_: object) -> int:
        assert args[:2] == ("kill", "--signal"), args
        target = self.find(args[3])
        if target is not None:
            self.signals.append((args[2], target["Id"]))
            del self.containers[target["Id"]]
        return 0

    def inspect(self, kind: str, ref: str, template: str) -> str | None:
        target = self.find(ref)
        if target is None:
            return None
        return json.dumps(target) if template == "{{json .}}" else str(target["State"]["Running"]).lower()

    def label(self, ref: str, key: str) -> str | None:
        target = self.find(ref)
        return None if target is None else target["Config"]["Labels"].get(key, "")

    def discard(self, kind: str, *refs: str) -> None:
        for ref in refs:
            self.containers.pop(ref, None)

    def labelled(self, kind: str, label: str) -> list[str]:
        return []

    def host_path(self, path: Path) -> Path:
        return path

    def root_remove(self, path: Path) -> None:
        shutil.rmtree(path)


class HarnessTestCase(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name) / "ivm-bench-work"
        silenced = patch("ivm_bench.services.harness.log")
        silenced.start()
        self.addCleanup(silenced.stop)


class AdmissionTests(HarnessTestCase):
    def test_stops_a_harness_whose_run_attempt_finished_then_admits(self) -> None:
        orphan = container("7001", 1)
        docker = FakeDocker(orphan)
        asked: list[tuple[str, int]] = []

        def finished(run_id: str, attempt: int) -> bool:
            asked.append((run_id, attempt))
            return True

        PairedHarness(docker, self.work).admit(finished)
        self.assertEqual(asked, [("7001", 1)])
        self.assertEqual(docker.signals, [("TERM", orphan["Id"])])
        self.assertTrue(self.work.is_dir())

    def test_refuses_while_the_harness_run_attempt_is_in_progress(self) -> None:
        docker = FakeDocker(container("7002", 2))
        with self.assertRaises(IvmBenchError) as refused:
            PairedHarness(docker, self.work).admit(lambda run_id, attempt: False)
        self.assertEqual(refused.exception.exit_code, BUSY)
        self.assertEqual(docker.signals, [])
        self.assertFalse(self.work.exists())

    def test_never_stops_a_container_it_cannot_attribute_or_check(self) -> None:
        foreign = [container("11", 1, work="/srv/elsewhere"), container("12", 1, name="ivm-bench-harness-99-1"),
                   container("13", 1, env=["PAIRED_RUN_ID=13"])]

        def finished(run_id: str, attempt: int) -> bool:
            self.assertEqual((run_id, attempt), ("14", 1))
            raise IvmBenchError("GitHub API GET actions/runs/14/attempts/1 failed: HTTP 404")

        docker = FakeDocker(*foreign, container("14", 1))
        with self.assertRaises(IvmBenchError) as refused:
            PairedHarness(docker, self.work).admit(finished)
        self.assertEqual(refused.exception.exit_code, BUSY)
        self.assertEqual((docker.signals, len(docker.containers)), ([], 4))


class CleanupTests(HarnessTestCase):
    def test_stops_only_the_harness_this_checkout_started_for_its_attempt(self) -> None:
        own = container("7001", 1, owner=str(self.work))
        later = container("7001", 2, owner=str(self.work))
        docker = FakeDocker(own, later)
        PairedHarness(docker, self.work).stop("7001.1")
        self.assertEqual(docker.signals, [("TERM", own["Id"])])
        self.assertIn(later["Id"], docker.containers)

    def test_leaves_a_same_named_harness_another_checkout_started(self) -> None:
        docker = FakeDocker(container("7001", 1))
        PairedHarness(docker, self.work).stop("7001.1")
        self.assertEqual((docker.signals, len(docker.containers)), ([], 1))


class BoundLeaseTests(HarnessTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.marker = self.work / "bench" / "mount" / ".paired-owner"
        self.marker.parent.mkdir(parents=True)
        self.marker.write_text(json.dumps(dict(run="42", attempt=1, ivm_bench_run_id="1" * 32)))
        self.docker = MagicMock()
        self.docker.host_path.side_effect = lambda p: p
        self.labels = {OWNER: str(self.work), engine.CI_ATTEMPT: "42.1", engine.CONTROLLER: "a" * 64}
        self.docker.label.side_effect = lambda ident, key: self.labels.get(key)
        self.docker.exists.return_value = False
        self.harness = PairedHarness(self.docker, self.work)
        self.api = MagicMock()
        self.api.env = dict(RUNNER_NAME="runner", GITHUB_TOKEN="offline", GITHUB_RUN_ID="43", GITHUB_RUN_ATTEMPT="1")
        self.job = dict(id=17, run_id=42, run_attempt=1, name=engine.MEASURE_JOB, runner_name="runner",
                        head_sha="b" * 40, status="completed", conclusion="cancelled")
        self.api.get_all.return_value = [self.job]
        self.api.get.return_value = dict(id=42, run_attempt=1, path=".github/workflows/ivm-bench.yaml",
                                         event="pull_request", repository=dict(full_name=SOURCE_REPO),
                                         head_repository=dict(full_name=SOURCE_REPO), head_sha="b" * 40,
                                         status="completed", conclusion="cancelled")

    def test_reclaims_bound_orphan_by_id_only_after_terminal_measurement(self):
        self.harness.release_orphan(self.api, "c" * 64)
        self.docker.stop_and_remove.assert_called_once_with("c" * 64)

    def test_live_controller_foreign_attempt_and_wrong_runner_refuse_recovery(self):
        for live, attempt, runner in [(True, "42.1", "runner"), (False, "42.2", "runner"), (False, "42.1", "other")]:
            self.docker.exists.return_value = live
            self.labels[engine.CI_ATTEMPT] = attempt
            self.job["runner_name"] = runner
            with self.assertRaises(IvmBenchError) as refused:
                self.harness.release_orphan(self.api, "c" * 64)
            self.assertEqual(refused.exception.exit_code, BUSY)
            self.docker.stop_and_remove.assert_not_called()

    def test_foreign_request_and_superseded_workspace_stop_before_cleanup(self):
        workspace = SimpleNamespace(env={"GITHUB_JOB": "measure"}, work_dir=self.work,
                                    actions=SimpleNamespace(run_id="42", attempt=2))
        with patch.object(measurement, "Docker", return_value=self.docker):
            for comparison in ("42.1", "42.2"):
                with self.assertRaises(IvmBenchError) as refused:
                    measurement.Cleanup().execute(SimpleNamespace(comparison=comparison), workspace)
                self.assertEqual(refused.exception.exit_code, BUSY)
        self.docker.label.assert_not_called()
        self.docker.lease.assert_not_called()


class LeasedEngine:
    """An engine whose lease a cancelled controller still holds for the next `busy` attempts to take it."""

    def __init__(self, busy: int) -> None:
        self.busy = busy

    @contextmanager
    def lease(self, name: str, **_: object) -> Iterator[None]:
        if self.busy:
            self.busy -= 1
            raise IvmBenchError(f"Another ivm-bench command holds {name} on this Docker engine", BUSY)
        yield

    def labelled(self, kind: str, label: str) -> list[str]:
        return []

    def discard(self, kind: str, *refs: str) -> None:
        pass


class EngineLeaseTests(unittest.TestCase):
    def test_waits_for_the_holder_to_release_the_engine(self) -> None:
        with patch("ivm_bench.services.engine.log"), patch("ivm_bench.services.engine.time.sleep") as slept:
            with engine.exclusive(LeasedEngine(busy=2), wait_s=60):
                pass
        self.assertEqual(slept.call_count, 2)

    def test_refuses_a_busy_engine_at_once_without_a_wait(self) -> None:
        with patch("ivm_bench.services.engine.time.sleep") as slept, self.assertRaises(IvmBenchError) as refused:
            with engine.exclusive(LeasedEngine(busy=1)):
                pass
        self.assertEqual(refused.exception.exit_code, BUSY)
        slept.assert_not_called()


if __name__ == "__main__":
    unittest.main()
