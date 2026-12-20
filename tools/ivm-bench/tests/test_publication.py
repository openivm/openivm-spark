"""Offline checks for the history and storage boundary of the SF100 report."""

import base64
import hashlib
import os
import unittest
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch
from urllib.parse import urlencode

from PIL import Image

from ivm_bench.adapters.storage import ACCOUNT, BASE_URL, CONTAINER, DEST, NAME, SAS, StorageSettings
from ivm_bench.commands import publication
from ivm_bench.context import RunLayout
from ivm_bench.domain.comparison import Comparison, Pin
from ivm_bench.domain.documents import canonical_json, evidence_id, write_json
from ivm_bench.domain.errors import IvmBenchError
from ivm_bench.domain.timing import difference
from ivm_bench.services.analysis import ModelInventory, cohort
from ivm_bench.services.export import verified_exports
from ivm_bench.services.history import _observation, bounds, document, history_blob
from ivm_bench.services.markdown import CommentRenderer, ReportLinks
from ivm_bench.services.retention import owned

PAIR = Comparison("github", "100", 1, 100, "a" * 40, "b" * 40, Pin("openivm/ivm-bench", "c" * 40),
                  Pin("openivm/openivm-site", "d" * 40), "browser@sha256:" + "e" * 64, "b" * 40, 10)
REPORT = dict(comparison_id=PAIR.id, main={"sha": PAIR.main_sha}, pr={"sha": PAIR.head_sha},
              main_started_at="2026-01-10T00:00:00.000Z", parquet_sha256="f" * 64, scale_factor=100,
              run_id=PAIR.run_id, run_attempt=PAIR.attempt, validation_status="not_run",
              bench_sha=PAIR.benchmark.commit, site_sha=PAIR.renderer.commit, tooling_sha=PAIR.tooling_sha,
              batches=[dict(batch=1, **difference(16, 16.0001)), dict(batch=2, **difference(10, 1))],
              e2e=difference(26, 17.0001))


def runs(run: int, threads: int = 1) -> dict:
    inputs = canonical_json(dict(generator="digen", manifest_sha256=evidence_id(str(run))))
    config = canonical_json(dict(dbt_threads=threads, batches=[1, 2]))
    row = dict(workflow="ivm-bench", workflow_job="measure", runner=f"runner-{run}", runner_os="Linux",
               runner_arch="X64", vm_size="Standard_E48as_v5", cpu_model="EPYC", cpu_logical_count=48,
               host_memory_bytes=405528395776 + run * 4096, input_manifest_json=inputs, input_id=evidence_id(inputs),
               engine_config_json=config, config_id=evidence_id(config), mode="paired", workload=PAIR.workload,
               scale_factor=100, batch_insert_pct_json='{"1":100,"2":1}', validation_mode="disabled",
               validation_status="not_run", protocol_json=canonical_json({"warmup": {"duration_s": run}}),
               engine_versions_json='{"spark":"4.1.0","scala":"2.13.17","delta":"4.2.0","java":"21"}')
    return {"main": dict(row, branch="main"), "pr": dict(row, pr_number=run)}


class HistoryTests(unittest.TestCase):
    def test_matching_pair_contributes_only_the_earlier_main_timings(self):
        rows = runs(42)
        for row in rows.values():
            row.update(comparison_id="42.1", benchmark_commit_sha="c" * 40, renderer_commit_sha="d" * 40)
        rows["main"].update(commit_sha="1" * 40, started_at=datetime(2026, 1, 3))
        rows["pr"]["commit_sha"] = "2" * 40
        report = dict(REPORT, history_cohort=cohort(runs(100)))
        timings = {"main": {1: 1057.88, 2: 248.76}, "pr": {1: 1009.03, 2: 252.78}}
        with patch("ivm_bench.services.history.paired_runs", return_value=({"ivmbench.comparison_id": "42.1"}, rows)), \
                patch("ivm_bench.services.history.SnapshotAnalyzer.measurements", return_value=({}, timings)):
            sample = _observation(None, Path("2" * 40 + ".parquet"), dict(run_id="42", run_attempt="1"),
                                  PAIR, report, ModelInventory({}))
        self.assertEqual(sample, dict(execution_id="42.1.main", commit_sha="1" * 40,
                                     started_at="2026-01-03T00:00:00.000Z", b1_s=1057.88, b2_s=248.76))

    def test_legacy_pr_uses_measured_plan_not_workflow_name_and_still_checks_inputs(self):
        rows = runs(1, threads=4)
        config = canonical_json(dict(dbt_threads=4))
        for row in rows.values():
            row.update(comparison_id="1.1", workflow="SF100 performance report", engine_config_json=config,
                       config_id=evidence_id(config), batch_insert_pct_json='{"1":100,"2":1,"3":2}')
        rows["main"]["started_at"] = datetime(2026, 1, 1)
        rows["pr"]["commit_sha"] = PAIR.head_sha
        meta = {"ivmbench.comparison_id": "1.1"}
        identity = dict(run_id="1", run_attempt="1")
        report = dict(REPORT, history_cohort=cohort(runs(2)))
        args = (None, Path(PAIR.parquet_name), identity, PAIR, report, ModelInventory({}))
        with patch("ivm_bench.services.history.paired_runs", return_value=(meta, rows)):
            self.assertIsNone(_observation(*args))
            with patch.dict(rows["pr"], input_id="mismatched"):
                with self.assertRaisesRegex(IvmBenchError, "input or configuration identity"):
                    _observation(*args)
            rows["pr"]["workflow"] = "ivm-bench"
            with self.assertRaisesRegex(IvmBenchError, "workflow identity"):
                _observation(*args)
            identity["run_attempt"] = "2"
            with self.assertRaisesRegex(IvmBenchError, "blob identity"):
                _observation(*args)

    def test_logical_cohort_across_runs_but_exact_inputs_within_a_pair(self):
        first, second = runs(1), runs(2)
        self.assertEqual(cohort(first), cohort(second))
        self.assertNotEqual(cohort(first), cohort(runs(2, threads=4)))
        for row in second.values():
            row["vm_size"] = "Standard_E16as_v5"
        self.assertNotEqual(cohort(first), cohort(second))
        second["pr"]["input_id"] = first["pr"]["input_id"]
        with self.assertRaises(IvmBenchError):
            cohort(second)

    def test_strict_batch_limits_even_when_e2e_improves(self):
        samples = [dict(execution_id=f"{i}.1.main", commit_sha=PAIR.main_sha, b1_s=s, b2_s=0,
                        started_at=f"2026-01-0{i}T00:00:00.000Z") for i, s in enumerate([10, 10, 12, 14, 14], 1)]
        short = document(PAIR, REPORT, samples[:4])
        self.assertEqual(short["bounds"], {"b1": None, "b2": None})
        history = document(PAIR, REPORT, samples[::-1])
        self.assertEqual(history["samples"], samples)
        self.assertEqual(history["bounds"]["b1"], dict(mean_s=12, lower_s=8, upper_s=16))
        self.assertEqual(bounds([0, 0, 0, 0, 10])["lower_s"], 0)
        digest = hashlib.sha256(canonical_json(history).encode()).hexdigest()
        body = CommentRenderer(ReportLinks.public(PAIR, digest)).render(REPORT, history)
        self.assertIn(f"&history={digest}#openivm/diff?", body)
        self.assertIn("[!WARNING]", body)
        self.assertIn("B1: PR exceeds", body)
        self.assertIn("PR 16.0001 s", body)
        self.assertIn("both main and PR above", body)
        self.assertNotIn("B2: PR exceeds", body)
        for invalid in (samples[0], dict(samples[0], execution_id=PAIR.execution_id("main")),
                        dict(samples[0], execution_id="99.1.main", started_at=REPORT["main_started_at"])):
            with self.assertRaises(IvmBenchError):
                document(PAIR, REPORT, [*samples, invalid])

    def test_receipt_must_match_presence_and_exact_digest_of_history(self):
        with TemporaryDirectory() as directory:
            out = Path(directory)
            Image.new("RGB", (2, 2)).save(out / "diff.png")
            receipt = dict(view="diff", layout="compact", main_execution_id=PAIR.execution_id("main"),
                           main_sha=PAIR.main_sha, pr_execution_id=PAIR.execution_id("pr"), pr_sha=PAIR.head_sha,
                           comparison_id=PAIR.id, parquet_etag="0xABC", parquet_sha256=REPORT["parquet_sha256"],
                           png_sha256=hashlib.sha256((out / "diff.png").read_bytes()).hexdigest(),
                           width=2, height=2, renderer_commit_sha=PAIR.renderer.commit)
            args = (out, PAIR, REPORT["parquet_sha256"], '"0xABC"')
            write_json(out / "diff.json", receipt)
            verified_exports(*args)
            with self.assertRaises(IvmBenchError):
                verified_exports(*args, "1" * 64)
            write_json(out / "diff.json", dict(receipt, history_sha256="1" * 64))
            verified_exports(*args, "1" * 64)
            for digest in (None, "2" * 64):
                with self.assertRaises(IvmBenchError):
                    verified_exports(*args, digest)


class StorageTests(unittest.TestCase):
    def test_retry_recovers_frozen_history_after_interrupted_parquet_upload(self):
        workspace = MagicMock()
        args = Namespace(comparison=PAIR.id, main=PAIR.main_sha)
        with TemporaryDirectory() as directory, patch.object(StorageSettings, "from_environment"), \
                patch.object(publication, "require_current"), patch.object(publication, "container_client"), \
                patch.object(publication.ModelInventory, "load"), patch.object(publication, "history") as history, \
                patch.object(publication, "publish_immutable") as freeze, \
                patch.object(publication.SnapshotPublisher, "publish") as upload:
            layout = RunLayout(Path(directory))
            layout.measurement.mkdir()
            layout.parquet(PAIR).write_bytes(b"pair")
            workspace.load_comparison.return_value = PAIR, layout
            digest = hashlib.sha256(b"pair").hexdigest()
            workspace.load_report.return_value = dict(REPORT, parquet_sha256=digest, parquet_bytes=4)
            history.collect.return_value = b"prior main"
            frozen = hashlib.sha256(history.collect.return_value).hexdigest()
            history.existing_digest.side_effect = [None, None, frozen]
            freeze.side_effect = [IvmBenchError("history failed"), None]
            upload.side_effect = [IvmBenchError("Parquet interrupted"), MagicMock(sha256=digest, etag='"0xABC"')]
            command = publication.PublishSnapshot()
            with patch.object(publication, "file_sha256", return_value=(digest, 257 << 20)), \
                    patch.dict(workspace.load_report.return_value, parquet_bytes=257 << 20):
                with self.assertRaisesRegex(IvmBenchError, "size"):
                    command.execute(args, workspace)
            freeze.assert_not_called()
            upload.assert_not_called()
            with self.assertRaisesRegex(IvmBenchError, "history failed"):
                command.execute(args, workspace)
            upload.assert_not_called()
            with self.assertRaisesRegex(IvmBenchError, "Parquet interrupted"):
                command.execute(args, workspace)
            with patch.object(publication, "log"):
                command.execute(args, workspace)
            history.verified_history.assert_called_once_with(PAIR, workspace.load_report.return_value, frozen)
            self.assertEqual(history.collect.call_count, 2)
            workspace.ci.return_value.output.assert_any_call("history_sha256", frozen)

    def test_only_quoted_container_service_sas_and_no_secret_in_diagnostics(self):
        now = datetime.now(timezone.utc)
        expiry = (now + timedelta(days=365)).strftime("%Y-%m-%dT%H:%MZ")
        scope = dict(sr="c", spr="https", sp="rwdl", sv="2023-11-03",
                     sig=base64.b64encode(bytes([251]) * 32).decode())
        url = BASE_URL + "?" + urlencode(dict(scope, se=expiry))
        raw = f'{NAME}={ACCOUNT}\n{DEST}={CONTAINER}\n{SAS}="{url}"\n'

        def parse(text):
            with patch.dict(os.environ, BASE64_ENV=base64.b64encode(text.encode()).decode()):
                return StorageSettings.from_environment()

        settings = parse(raw)
        self.assertNotIn("sig=", repr(settings))
        self.assertEqual(settings.environment(), {NAME: ACCOUNT, DEST: CONTAINER, SAS: url})
        start = now - timedelta(minutes=5)
        grant = BASE_URL + "?" + urlencode(dict(scope, st=start.strftime("%Y-%m-%dT%H:%M:%S.0000000Z"),
                                               se=(start + timedelta(days=365)).strftime("%Y-%m-%dT%H:%M:%SZ")))
        self.assertEqual(parse(raw.replace(url, grant).replace('"', "'")).sas_url, grant)
        for bad in (raw.replace('"', ""), raw.replace("rwdl", "racwdl"), raw.replace("spr=https", "spr=http"),
                    raw.replace("sr=c", "sr=b"), raw.replace(BASE_URL, BASE_URL + "/other"),
                    raw.replace("se=20", "se=19"), raw.replace("?", "?ss=b&"), raw.replace("?", "?sp=rwdl&"),
                    raw.replace("?", "?st=" + (now - timedelta(days=2)).strftime("%Y-%m-%dT%H:%MZ") + "&"),
                    raw.replace(SAS, "BENCHMARK_STORAGE_ACCOUNT_KEY")):
            with self.assertRaises(IvmBenchError) as failure:
                parse(bad)
            self.assertNotIn("sig=", str(failure.exception))

    def test_retention_requires_exact_history_ownership(self):
        blob = history_blob(PAIR, REPORT, "1" * 64)
        self.assertTrue(owned(blob.name, blob.meta))
        for field in ("producer", "pr_sha", "run_id", "run_attempt", "role", "sha256", "parquet_sha256"):
            self.assertFalse(owned(blob.name, {**blob.meta, field: "wrong"}))
        self.assertFalse(owned("archive/" + blob.name, blob.meta))
