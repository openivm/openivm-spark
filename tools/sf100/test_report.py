import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import duckdb

import report


def encoded(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


class PairedReportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.sha, self.bench, self.site = ("a" * 40, "b" * 40, "c" * 40)
        self.cid = "123.4"
        self.path = self.root / (self.sha + ".parquet")
        self.inventory = self.root / "inventory.json"
        self.manifest = self.root / "paired-manifest.json"
        self.out = self.root / "report"
        self.args = Namespace(parquet=self.path, inventory=self.inventory, manifest=self.manifest,
                              main=self.sha, head=self.sha, bench=self.bench, site=self.site,
                              run="123", attempt="4", out=self.out)
        self.nodes = [{"model_id": f"model.tpcdi.query_{i}", "model_name": f"query_{i}",
                       "layer": "bronze" if i < 17 else "silver" if i < 31 else "gold"}
                      for i in range(49)]
        self.inventory.write_text(encoded(dict(schema="ivmbench.model-inventory/1",
                                              workload="tpc-di/standard", engine=report.ENGINE,
                                              models_per_batch=49, models=self.nodes)))
        h = "sha256:" + "d" * 64
        ins = dict(workload="standard", scale_factor=100, generator="digen",
                   generator_revision=self.bench, batch_insert_pct=report.MIX, delta_table_count=12,
                   manifest_sha256=h)
        conf = {"openivm_validate": False, "dbt_threads": 4, "schedule": "serial",
                "delta_merge_materialize_source": "none", "delta_merge_fail_source_cached": False}
        input_id = "sha256:" + hashlib.sha256(encoded(ins).encode()).hexdigest()
        config_id = "sha256:" + hashlib.sha256(encoded(conf).encode()).hexdigest()
        protocol = dict(warmup=dict(performed=True, engine="spark", measured=False, duration_s=5),
                        measured_passes=1, order=["main", "pr"], same_machine=True,
                        state="fresh_per_execution")
        self.rows, self.legs = [], []
        for offset, role in enumerate(report.ROLES):
            identity = dict(comparison_role=role, execution_id=f"{self.cid}.{role}", commit_sha=self.sha)
            start = datetime(2026, 1, 1) + timedelta(hours=offset)
            self.rows.append(dict(identity, section="run", comparison_id=self.cid,
                                  execution_order=offset+1, source_repo="openivm/openivm-spark",
                                  benchmark_repo="openivm/ivm-bench", benchmark_commit_sha=self.bench,
                                  renderer_commit_sha=self.site, run_id="123", run_attempt=4,
                                  job_url=report.SOURCE + "/actions/runs/123/job/456",
                                  run_url=report.SOURCE + "/actions/runs/123", runner="runner", mode="paired",
                                  workload=report.WORKLOAD, scale_factor=100, started_at=start,
                                  finished_at=start+timedelta(minutes=1), batch_insert_pct_json=encoded(report.MIX),
                                  input_id=input_id, config_id=config_id, input_manifest_json=encoded(ins),
                                  source_pin_repos_json=encoded(dict(openivm="openivm/openivm", lpts="cwida/lpts")),
                                  engine_config_json=encoded(conf), protocol_json=encoded(protocol),
                                  engine_versions_json=encoded(dict(spark="4.1.0", scala="2.13.17",
                                                                    java="21.0.4", delta="4.2.0")),
                                  source_pins_json=encoded(dict(openivm_spark=self.sha, openivm=self.bench,
                                                                lpts=self.site, duckdb=self.bench,
                                                                tpcdi_generator=self.bench)),
                                  artifact_hashes_json=encoded(dict(native_bundle=h, runtime_image=h,
                                                                    spark_openivm_jar=h)),
                                  validation_mode="disabled", validation_status="not_run"))
            wall = [10., 20., 30.] if role == "main" else [25., 35., 45.]
            self.legs.append(dict(role=role, execution_id=identity["execution_id"], commit_sha=self.sha,
                                  e2e_s=sum(wall), batch_s=wall))
            for batch in report.BATCHES:
                scope = dict(identity, batch=batch, engine=report.ENGINE)
                self.rows.append(dict(scope, section="engine_batch", status="succeeded",
                                      duration_s=wall[batch-1], models_total=49,
                                      models_failed=0, models_skipped=0))
                for i, node in enumerate(self.nodes):
                    seconds = [0., 10., 20.][(i+batch) % 3]
                    self.rows.append(dict(scope, **node, section="model", resource_type="model",
                                          status="success", execution_time_s=seconds + offset * 3))
        self.base_manifest = dict(schema="ivmbench.paired-manifest/1", comparison_id=self.cid,
                                  parquet=self.path.name, executions=self.legs, input_id=input_id, config_id=config_id,
                                  validation_mode="disabled", validation_status="not_run",
                                  benchmark_commit_sha=self.bench)

    def write(self, dataset="ci"):
        keys = sorted(set().union(*(row.keys() for row in self.rows)))
        types = {float: "DOUBLE", int: "INTEGER", datetime: "TIMESTAMP", str: "VARCHAR"}
        schema = [f'"{k}" {types[type(next(row[k] for row in self.rows if k in row))]}' for k in keys]
        counts = dict(report.Counter(r["section"] for r in self.rows))
        kv = {"ivmbench.schema_version": "1.1", "ivmbench.kind": "paired-comparison",
              "ivmbench.comparison_id": self.cid, "dataset": dataset, "workload": report.WORKLOAD,
              "section_rows": encoded(counts)}
        literal = lambda s: "'" + s.replace("'", "''") + "'"
        fields = ", ".join(f"{literal(k)}: {literal(v)}" for k, v in kv.items())
        with duckdb.connect(":memory:") as db:
            db.execute("CREATE TABLE fixture (" + ", ".join(schema) + ")")
            db.executemany("INSERT INTO fixture VALUES (" + ",".join("?" for _ in keys) + ")",
                           [[row.get(k) for k in keys] for row in self.rows])
            db.execute(f"COPY fixture TO {literal(str(self.path))} (FORMAT PARQUET, KV_METADATA {{{fields}}})")
        data = self.path.read_bytes()
        manifest = dict(self.base_manifest, parquet_bytes=len(data),
                        parquet_sha256="sha256:" + hashlib.sha256(data).hexdigest())
        self.manifest.write_text(encoded(manifest))

    def cli(self):
        return subprocess.run([sys.executable, report.__file__,
                               *(v for k, x in vars(self.args).items() for v in ("--"+k, str(x)))],
                              capture_output=True, text=True, check=False)

    def test_slowdown_delivers_complete_same_sha_report(self):
        self.write()
        result = self.cli()
        self.assertEqual(result.returncode, 0, result.stderr)
        r = json.loads((self.out/"report.json").read_text())
        self.assertNotEqual(r["main"]["execution_id"], r["pr"]["execution_id"])
        self.assertEqual(r["e2e"]["verdict"], "slower")
        self.assertEqual((r["e2e"]["main_s"], r["e2e"]["pr_s"]), (60, 105))
        self.assertEqual(r["mean_query"]["delta_s"], 3)
        self.assertEqual(r["matched_queries"], 147)
        self.assertEqual(sum(r["verdict_counts"].values()), 147)
        text = (self.out/"comment.md").read_text(encoding="utf-8")
        self.assertEqual(text.splitlines()[:2], ["<!-- openivm-sf100-report -->",
                          f"<!-- run:123 attempt:4 head:{self.sha} -->"])
        self.assertEqual(text.count("<details>"), 4)
        self.assertIn("Parity: not checked", text)
        self.assertIn("failSourceCachedAfterMaterialization <code>false</code>", text)
        self.assertEqual(text.count(f"/{self.sha}.123.4."), 4)
        self.assertIn("#openivm/overview?sf=100&role=pr", text)
        self.assertIn("https%3A%2F%2Fivmbench", text)
        with patch.object(report, "COMMENT_LIMIT", len(text.encode("utf-8"))-1):
            with self.assertRaisesRegex(ValueError, "comment budget"):
                report.render(r)

    def test_identical_tampering_on_both_roles_invalidates_digest(self):
        for field, key, value, error in (
            ("input_manifest_json", "delta_table_count", 19, "Prepared input digest"),
            ("engine_config_json", "schedule", "parallel", "Engine configuration digest"),
        ):
            with self.subTest(field=field):
                runs = [r for r in self.rows if r["section"] == "run"]
                originals = [r[field] for r in runs]
                for r in runs:
                    r[field] = encoded(dict(json.loads(r[field]), **{key: value}))
                self.write()
                with self.assertRaisesRegex(ValueError, error):
                    report.analyze(self.args)
                for r, original in zip(runs, originals):
                    r[field] = original

    def test_missing_delta_merge_setting_is_rejected(self):
        for row in self.rows:
            if row["section"] == "run":
                conf = json.loads(row["engine_config_json"])
                del conf["delta_merge_fail_source_cached"]
                row["engine_config_json"] = encoded(conf)
                row["config_id"] = "sha256:" + hashlib.sha256(row["engine_config_json"].encode()).hexdigest()
        self.write()
        with self.assertRaisesRegex(ValueError, "Delta MERGE"):
            report.analyze(self.args)

    def test_evidence_digest_uses_stored_utf8_bytes(self):
        for row in self.rows:
            if row["section"] == "run":
                row["engine_config_json"] += " "
        self.write()
        with self.assertRaisesRegex(ValueError, "Engine configuration digest"):
            report.analyze(self.args)

    def test_equal_counts_cannot_hide_missing_or_wrong_models(self):
        for row in self.rows:
            if row["section"] == "model" and row["model_id"] == self.nodes[0]["model_id"]:
                row.update(self.nodes[1])
        self.write()
        result = self.cli()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.out/"comment.md").exists())

    def test_synthetic_dataset_never_accepted_by_cli(self):
        self.write("synthetic")
        self.assertNotEqual(self.cli().returncode, 0)
        self.assertEqual(report.analyze(self.args, dataset="synthetic")["matched_queries"], 147)

    def test_bad_evidence_does_not_render(self):
        for key, value in (("config_id", "sha256:" + "1"*64), ("renderer_commit_sha", self.sha)):
            with self.subTest(key=key):
                row = next(r for r in self.rows if r["section"] == "run" and r["comparison_role"] == "pr")
                old, row[key] = row[key], value
                self.write()
                with self.assertRaises(ValueError):
                    report.analyze(self.args)
                row[key] = old
        self.write()
        original = json.loads(self.manifest.read_text())
        for key, value in (("parquet_sha256", "sha256:" + "0"*64), ("parquet_bytes", 0),
                           ("input_id", "sha256:"+"1"*64),
                           ("executions", [dict(self.legs[0], e2e_s=12345), self.legs[1]])):
            with self.subTest(manifest=key):
                self.manifest.write_text(encoded(dict(original, **{key: value})))
                with self.assertRaises(ValueError):
                    report.analyze(self.args)

    def test_failed_or_nonfinite_model_rejected(self):
        row = next(r for r in self.rows if r["section"] == "model")
        for key, value in (("execution_time_s", -1.), ("execution_time_s", math.nan),
                           ("execution_time_s", math.inf), ("status", "skipped")):
            with self.subTest(key=key, value=value):
                old, row[key] = row[key], value
                self.write()
                with self.assertRaises(ValueError):
                    report.analyze(self.args)
                row[key] = old

    def test_e2e_threshold_uses_the_recorded_batch_decimals(self):
        values = {"main": [10.1, 10.1, 10.1], "pr": [10.1, 10.1, 15.1]}
        for row in self.rows:
            if row["section"] == "engine_batch":
                row["duration_s"] = values[row["comparison_role"]][row["batch"] - 1]
        for leg in self.legs:
            wall = values[leg["role"]]
            leg.update(e2e_s=sum(wall), batch_s=wall)
        self.write()
        e2e = report.analyze(self.args)["e2e"]
        self.assertEqual((e2e["main_s"], e2e["pr_s"], e2e["delta_s"], e2e["verdict"]),
                         (30.3, 35.3, 5, "within_margin"))

    def test_strict_symmetric_guardrails(self):
        for pr in (9.35, 12.65):
            self.assertEqual(report.difference(11, pr, 1)["verdict"], "within_margin")
        for base, delta, floor in [(100, 15, 1), (100, 15, 5), (5, 1, 1), (10, 5, 5)]:
            for sign, verdict in [(-1, "faster"), (1, "slower")]:
                self.assertEqual(report.difference(base, base+sign*delta, floor)["verdict"], "within_margin")
                self.assertEqual(report.difference(base, base+sign*(delta+0.001), floor)["verdict"], verdict)
        zero = report.difference(0, 8, 1)
        self.assertEqual((zero["delta_s"], zero["delta_pct"], zero["verdict"]), (8, None, "no_baseline"))
        self.assertNotIn("@reviewers", report.inline("x|</code>@reviewers"))
        self.assertNotIn("|", report.inline("x|</code>@reviewers"))

    @unittest.skipUnless(os.environ.get("SF100_PRODUCER_FIXTURE"),
                         "Set SF100_PRODUCER_FIXTURE to the producer fixture directory")
    def test_producer_fixture(self):
        root = Path(os.environ["SF100_PRODUCER_FIXTURE"])
        manifest = root/"paired-manifest.json"
        m = json.loads(manifest.read_text())
        main, pr = m["executions"]
        run, attempt = m["comparison_id"].split(".")
        path = root/"fixture.parquet"
        with duckdb.connect(":memory:") as db:
            site, = db.execute("SELECT renderer_commit_sha FROM read_parquet(?) WHERE section='run' "
                               "AND comparison_role='main'", [str(path)]).fetchone()
        args = Namespace(parquet=path, manifest=manifest, inventory=root/"spark-openivm-model-inventory.json",
                         main=main["commit_sha"], head=pr["commit_sha"], bench=m["benchmark_commit_sha"],
                         site=site, run=run, attempt=attempt)
        self.assertEqual(report.analyze(args, dataset="synthetic")["matched_queries"], 147)
        with self.assertRaisesRegex(ValueError, "dataset"):
            report.analyze(args)


if __name__ == "__main__":
    unittest.main()
