"""Offline admission checks: neither Docker nor GitHub is contacted."""

import fcntl
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from ivm_bench.adapters.docker import Docker, LEASE_ID
from ivm_bench.commands import measurement
from ivm_bench.domain.comparison import SOURCE_REPO
from ivm_bench.domain.documents import write_json
from ivm_bench.domain.errors import BUSY, IvmBenchError
from ivm_bench.services import engine
from ivm_bench.services.harness import HARNESS, OWNER, PairedHarness

LEASE, WRAPPER, CHILD, NETWORK, OTHER = (letter * 64 for letter in "abcde")
UUID = "1" * 32
MARKER = dict(run="42", attempt=1, ivm_bench_run_id=UUID)
ATTEMPT = "org.openivm.ivm-bench.actions-attempt"
CONTROLLER = "org.openivm.ivm-bench.controller"


class OfflineDocker(Docker):
    """Exercise the real lease, stop, removal and survivor checks against an in-memory inventory."""

    def __init__(self, work):
        self.prefix = ["docker"]
        self._self = {"image": "test", "id": "f" * 64}
        self.resources = {
            WRAPPER: ("container", {engine.WORKLOAD: "harness", OWNER: str(work)}),
            CHILD: ("container", {engine.RUN_LABEL: UUID}),
            NETWORK: ("network", {engine.RUN_LABEL: UUID}),
        }
        self.wrapper_name = "/ivm-bench-harness-42-1"
        self.stopped = []
        self.removed = []
        self.survivor = None
        self.waited = []

    def host_path(self, path):
        return path

    def _started(self, holder, name, lease_id):
        return LEASE not in self.resources

    def label(self, container, key):
        return self.resources[container][1].get(key, "") if container in self.resources else None

    def labelled(self, kind, label):
        key, _, value = label.partition("=")
        return [ident for ident, (resource, labels) in self.resources.items()
                if kind == resource and key in labels and (not value or labels[key] == value)]

    def inspect(self, kind, name, template):
        if name == engine.ENGINE_LEASE:
            return f"{LEASE} running {self.label(LEASE, LEASE_ID)}"
        if template == "{{.Name}}":
            return self.wrapper_name
        return name if name in self.resources else None

    def run(self, *args, **kwargs):
        if args[:2] == ("container", "stop"):
            self.stopped.extend(args[4:])
            return ""
        if args[:2] == ("container", "wait"):
            self.waited.append(args[2])
            if self.survivor == args[2]:
                raise IvmBenchError("wait timed out")
            del self.resources[args[2]]
            return "0"
        assert args[:2] == ("container", "ls")
        return " ".join(self.labelled("container", args[args.index("--filter") + 1].removeprefix("label=")))

    def remove(self, argv, **kwargs):
        assert argv[:3] in (["docker", "rm", "--force"], ["docker", "network", "rm"])
        for ident in argv[3:]:
            self.removed.append(ident)
            if ident != self.survivor:
                del self.resources[ident]

    def root_remove(self, path):
        path.rename(path.with_name("removed"))


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name) / "work"
        self.marker = self.work / "bench" / "mount" / ".paired-owner"
        write_json(self.marker, MARKER)
        self.docker = OfflineDocker(self.work)
        self.job = dict(id=101, run_id=42, run_attempt=1, name="Measure main and PR on Spark 4.1",
                        runner_name="runner", head_sha="a" * 40, status="completed", conclusion="cancelled")
        self.run_info = dict(id=42, run_attempt=1, event="pull_request", path=".github/workflows/ivm-bench.yaml",
                             status="completed", conclusion="cancelled", head_sha="a" * 40,
                             repository=dict(full_name=SOURCE_REPO), head_repository=dict(full_name=SOURCE_REPO))
        self.api = MagicMock()
        self.api.env = dict(GITHUB_TOKEN="offline", GITHUB_RUN_ID="42", GITHUB_RUN_ATTEMPT="2", RUNNER_NAME="runner")
        self.api.get_all.return_value = [self.job]
        self.api.get.return_value = self.run_info
        self.workspace = MagicMock(work_dir=self.work, env={"GITHUB_JOB": "measure"})
        self.workspace.actions = SimpleNamespace(run_id="42", attempt=2, output=MagicMock(),
                                                 pull_request={"title": "test", "head": {"ref": "test"}})
        self.workspace.github.return_value = self.api
        self.measure = self.enterContext(patch.object(PairedHarness, "measure"))
        self.enterContext(patch("ivm_bench.commands.measurement.log"))
        self.enterContext(patch.object(measurement, "Docker", return_value=self.docker))
        self.enterContext(patch("ivm_bench.services.harness.log"))
        self.enterContext(patch("ivm_bench.adapters.docker.process.run", side_effect=self.docker.remove))
        self.holder = self.enterContext(patch("ivm_bench.adapters.docker.subprocess.Popen"))
        self.sleep = self.enterContext(patch("time.sleep"))

    def admit(self):
        with patch.object(PairedHarness, "cleanup"):
            measurement.measure(self.workspace, SimpleNamespace(id="42.2"))

    def refuse(self):
        with self.assertRaises(IvmBenchError) as error:
            self.admit()
        self.assertEqual(error.exception.exit_code, BUSY)
        self.assertEqual(self.docker.stopped, [])
        self.assertEqual(self.docker.removed, [])
        self.measure.assert_not_called()
        self.assertTrue(self.work.is_dir())

    def lease(self):
        labels = {LEASE_ID: "0" * 32, OWNER: str(self.work), ATTEMPT: "42.1", CONTROLLER: OTHER}
        self.docker.resources[LEASE] = ("container", labels)
        return labels

    def cleanup(self):
        self.workspace.actions.attempt = 1
        measurement.Cleanup().execute(SimpleNamespace(comparison=None), self.workspace)

    def test_cancellation_waits_for_its_own_lease_then_clears_the_attempt_without_a_token(self):
        self.lease()[CONTROLLER] = self.docker.container["id"]
        self.docker.resources[WRAPPER][1][CONTROLLER] = self.docker.container["id"]
        self.cleanup()
        self.assertEqual(self.docker.waited, [LEASE])
        self.assertEqual(self.holder.call_count, 2)
        self.assertEqual(self.docker.stopped, [WRAPPER, CHILD])
        self.assertEqual(self.docker.removed, [WRAPPER, CHILD, NETWORK])
        self.assertFalse(self.docker.resources)
        self.workspace.github.assert_not_called()

    def test_cleanup_never_takes_a_foreign_or_still_live_lease(self):
        labels = self.lease()
        self.docker.survivor = LEASE
        for controller in (OTHER, self.docker.container["id"]):
            with self.subTest(controller=controller):
                labels[CONTROLLER] = controller
                with self.assertRaises(IvmBenchError) as error:
                    self.cleanup()
                self.assertEqual(error.exception.exit_code, BUSY)
                self.assertEqual(self.docker.stopped, [])
                self.assertEqual(self.docker.removed, [])
        self.assertEqual(self.docker.waited, [LEASE])

    def test_late_cleanup_cannot_erase_the_next_attempt(self):
        write_json(self.marker, dict(MARKER, attempt=2))
        with self.assertRaises(IvmBenchError) as error:
            self.cleanup()
        self.assertEqual(error.exception.exit_code, BUSY)
        self.assertEqual(self.docker.removed, [])
        self.assertTrue(self.marker.is_file())

    def test_failed_cleanup_script_still_releases_owned_workloads_and_reports_failure(self):
        self.docker.resources[WRAPPER][1][CONTROLLER] = self.docker.container["id"]
        script = self.work / "bench" / HARNESS
        script.parent.mkdir(parents=True)
        script.touch()
        with patch.object(PairedHarness, "_sibling", return_value=1), \
                self.assertRaisesRegex(IvmBenchError, "cleanup failed"):
            self.cleanup()
        self.assertFalse(self.docker.resources)

    def test_empty_engine_needs_no_prior_job_lookup(self):
        self.docker.resources.clear()
        self.marker.unlink()
        self.admit()
        self.api.get_all.assert_not_called()
        self.measure.assert_called_once()

    def test_reclaims_only_the_previous_attempt_after_its_measure_job_and_delivery_stop(self):
        self.api.get.side_effect = [dict(self.run_info, status="in_progress", conclusion=None), self.run_info]
        self.admit()
        self.api.get_all.assert_called_once_with("actions/runs/42/attempts/1/jobs?per_page=100", "jobs")
        self.api.get.assert_called_with("actions/runs/42/attempts/1")
        self.sleep.assert_called_once()
        self.assertEqual(self.docker.stopped, [WRAPPER, CHILD])
        self.assertEqual(self.docker.removed, [WRAPPER, CHILD, NETWORK])
        self.measure.assert_called_once()

    def test_reclaims_the_bound_lease_by_id_then_acquires_a_new_one(self):
        self.lease()
        self.admit()
        self.assertEqual(self.docker.removed, [LEASE, WRAPPER, CHILD, NETWORK])
        self.assertEqual(self.holder.call_count, 2)
        argv = self.holder.call_args.args[0]
        self.assertIn(f"{ATTEMPT}=42.2", argv)
        self.assertIn(f"{CONTROLLER}={'f' * 64}", argv)
        self.assertNotIn("offline", " ".join(argv))
        self.measure.assert_called_once()

    def test_terminal_job_does_not_authorize_an_unbound_lease_or_a_live_controller(self):
        labels = self.lease()
        self.docker.resources[OTHER] = ("container", {})
        self.refuse()
        del self.docker.resources[OTHER]
        labels[ATTEMPT] = "42.2"
        self.refuse()
        del labels[ATTEMPT]
        self.refuse()

    def test_live_queued_wrong_attempt_or_wrong_runner_never_authorizes_takeover(self):
        self.lease()
        for change in (dict(status="in_progress"), dict(status="queued"), dict(run_attempt=2),
                       dict(runner_name="other"), dict(name="Resolve revisions"), dict(conclusion="skipped")):
            with self.subTest(change=change):
                self.api.get_all.return_value = [dict(self.job, **change)]
                self.refuse()
        self.api.get_all.return_value = [self.job, self.job]
        self.refuse()

    def test_failure_to_read_actions_or_a_nonterminal_attempt_stays_busy(self):
        self.api.get.side_effect = IvmBenchError("HTTP 403")
        self.refuse()
        self.api.get.side_effect = None
        self.api.get.return_value = dict(self.run_info, status="in_progress", conclusion=None)
        self.refuse()
        self.assertLessEqual(self.sleep.call_count, 9)
        self.api.get.return_value = dict(self.run_info, head_sha="b" * 40)
        self.refuse()
        self.api.get_all.side_effect = TimeoutError()
        self.refuse()

    def test_another_live_run_or_network_prevents_even_partial_cleanup(self):
        self.lease()
        for kind in ("container", "network"):
            with self.subTest(kind=kind):
                self.docker.resources["9" * 64] = (kind, {engine.RUN_LABEL: "2" * 32})
                self.refuse()
        self.api.get.assert_not_called()

    def test_local_measurement_never_reaps_a_running_harness(self):
        self.workspace.actions = None
        self.refuse()
        self.workspace.github.assert_not_called()

    def test_unverified_harness_or_marker_stays_busy(self):
        self.docker.wrapper_name = "/ivm-bench-harness-42-2"
        self.refuse()
        self.docker.wrapper_name = "/ivm-bench-harness-42-1"
        self.marker.unlink()
        self.refuse()
        for change in (dict(attempt=True), dict(run="../42"), dict(ivm_bench_run_id="bad")):
            write_json(self.marker, dict(MARKER, **change))
            self.refuse()
        self.api.get_all.assert_not_called()

    def test_marker_change_during_proof_is_not_followed(self):
        def change(_):
            write_json(self.marker, dict(MARKER, attempt=2))
            return self.run_info
        self.api.get.side_effect = change
        self.refuse()

    def test_a_reused_harness_name_during_drain_never_authorizes_the_replacement(self):
        def replace(_):
            self.docker.resources[OTHER] = self.docker.resources.pop(WRAPPER)
            return self.run_info
        self.api.get.side_effect = replace
        self.refuse()

    def test_a_surviving_resource_keeps_the_marker_and_prevents_admission(self):
        self.docker.survivor = NETWORK
        with self.assertRaisesRegex(IvmBenchError, "Could not remove network"):
            self.admit()
        self.assertTrue(self.marker.is_file())
        self.measure.assert_not_called()

    def test_a_live_workspace_lock_still_blocks_reclaim_without_a_wrapper(self):
        del self.docker.resources[WRAPPER]
        paired = self.marker.parent / "paired"
        paired.mkdir()
        with (paired / ".lock").open("wb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.refuse()
