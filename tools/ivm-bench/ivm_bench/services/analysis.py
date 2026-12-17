"""Validate one paired snapshot completely, then pair main and PR timings by exact identity."""

import json
import math
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from ivm_bench.domain.comparison import BATCHES, DBT_THREADS, ROLES, SOURCE_REPO, Comparison
from ivm_bench.domain.documents import canonical_json, evidence_id, file_sha256, json_object, read_json_object
from ivm_bench.domain.errors import require
from ivm_bench.domain.timing import E2E_FLOOR_S, LABELS, QUERY_FLOOR_S, difference, is_number, seconds

ENGINE = "spark-openivm"
INVENTORY = "tools/spark-openivm-model-inventory.json"
# Insert percentage of every generated batch; a snapshot records only the batches it ran.
INSERT_PCT = {1: 100, 2: 1, 3: 2}
MIX = {str(b): INSERT_PCT[b] for b in BATCHES}
SECTIONS = {"run", "engine_batch", "model", "operator", "lineage", "resource", "log"}
# Every published snapshot is CI-shaped; producer fixtures use another dataset label and are refused.
DATASET = "ci"
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
JAVA_21 = re.compile(r"21(?:[.+_-][A-Za-z0-9._+-]+)?")
PIN_REPO = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}/[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
RUN_FIELDS = """
    comparison_id, comparison_role, execution_order, execution_id, commit_sha,
    source_repo, benchmark_repo, benchmark_commit_sha, renderer_commit_sha,
    run_id, run_attempt, run_url, runner, job_url, mode, workload, scale_factor,
    started_at, finished_at, batch_insert_pct_json, input_id, config_id,
    input_manifest_json, engine_config_json, protocol_json, engine_versions_json,
    source_pins_json, source_pin_repos_json, artifact_hashes_json, validation_mode, validation_status
"""
CI_FIELDS = """, branch, pr_number, workflow, workflow_job, runner_os, runner_arch, vm_size,
    cpu_model, cpu_logical_count, host_memory_bytes
"""


def matches(pattern: re.Pattern[str], value: object) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def exact_mix(value: object) -> bool:
    return isinstance(value, dict) and value == MIX and all(is_number(x) for x in value.values())


def recorded(value: object) -> str:
    """Quote a recorded setting in a diagnostic, bounded so malformed evidence cannot flood the log."""
    text = json.dumps(value)
    return text if len(text) <= 40 else text[:39] + "…"


def unsupported(setting: str, value: object, supported: object, tooling_sha: str) -> str:
    return (f"Measured with {setting}={recorded(value)}, but this tooling reports only {setting}={supported}; "
            f"run report from the measurement's tooling commit {tooling_sha} instead of measuring again")


def requested_batches(value: object) -> bool:
    return isinstance(value, list) and all(type(b) is int for b in value) and value == list(BATCHES)


def declared_batches(document: dict[str, Any]) -> object:
    """The batches a run declares it executed; rows that merely lack a batch never prove it was skipped."""
    return document.get("batches", [1, 2, 3])  # Harness versions before PAIRED_BATCHES always ran all three.


def file_identity(path: Path) -> tuple[int, ...]:
    st = path.stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def paired_runs(db: Any, path: Path, *, ci: bool) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    raw = db.execute("SELECT key, value FROM parquet_kv_metadata(?)", [str(path)]).fetchall()
    meta = {k.decode(): v.decode() for k, v in raw}
    require(len(meta) == len(raw) and meta.get("ivmbench.schema_version") == "1.1"
            and meta.get("ivmbench.kind") == "paired-comparison" and meta.get("dataset") == DATASET,
            "Wrong Parquet comparison metadata or dataset")
    db.read_parquet(str(path), hive_partitioning=False).create_view("snapshot", replace=True)
    fields = RUN_FIELDS + (CI_FIELDS if ci else "")
    result = db.execute(f"SELECT {fields} FROM snapshot WHERE section='run' LIMIT 3")
    names = [col[0] for col in result.description]
    rows = [dict(zip(names, values)) for values in result.fetchall()]
    runs = {row["comparison_role"]: row for row in rows}
    require(len(rows) == 2 and set(runs) == set(ROLES), "Expected exactly one main and one PR execution")
    return meta, runs


def utc_start(row: dict[str, Any]) -> str:
    # The paired Parquet stores UTC as a timezone-free TIMESTAMP.
    start = row["started_at"]
    require(isinstance(start, datetime) and start.tzinfo is None, "Invalid UTC measurement start")
    return start.replace(tzinfo=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def is_pr_measurement(runs: dict[str, dict[str, Any]]) -> bool:
    """A workflow rename is not a protocol change, but both legs must describe the same job."""
    main, pr = runs["main"], runs["pr"]
    require((main["workflow"], main["workflow_job"]) == (pr["workflow"], pr["workflow_job"]),
            "Inconsistent paired workflow identity")
    return (bool(main["workflow"]) and main["workflow_job"] == "measure" and main["branch"] == "main"
            and type(pr["pr_number"]) is int and pr["pr_number"] > 0)


def cohort(runs: dict[str, dict[str, Any]]) -> str:
    """Logical equivalence across CI pairs, not the physical identity required inside each pair."""
    main, pr = runs["main"], runs["pr"]
    for field, identifier in (("input_manifest_json", "input_id"), ("engine_config_json", "config_id")):
        require(main[identifier] == pr[identifier] == evidence_id(main[field]) == evidence_id(pr[field]),
                "Inconsistent paired input or configuration identity")
    machine = ("runner_os", "runner_arch", "vm_size", "cpu_model", "cpu_logical_count", "host_memory_bytes")
    require(all(main[key] and main[key] == pr[key] for key in machine), "Missing or inconsistent machine class")
    hardware = {key: main[key] for key in machine[:-1]}
    # Equivalent VMs report slightly different usable memory after boot.
    hardware["memory_gib"] = round(main["host_memory_bytes"] / (1 << 30))
    inputs = json_object(main["input_manifest_json"])
    del inputs["manifest_sha256"]
    protocol = json_object(main["protocol_json"])
    seconds(protocol["warmup"].pop("duration_s"))
    versions = json_object(main["engine_versions_json"])
    return evidence_id(canonical_json([
        main["mode"], main["workload"], main["scale_factor"], json_object(main["batch_insert_pct_json"]),
        inputs, json_object(main["engine_config_json"]), main["validation_mode"], main["validation_status"],
        protocol, hardware, versions["spark"], versions["scala"], versions["delta"], versions["java"].split(".")[0],
    ]))


@dataclass(frozen=True)
class ModelInventory:
    """The pinned benchmark's 49 Spark OpenIVM models: model_id -> (name, layer)."""

    models: dict[str, tuple[str, str]]

    @classmethod
    def load(cls, path: Path) -> "ModelInventory":
        spec = read_json_object(path)
        require((spec["schema"], spec["engine"], spec["workload"], spec["models_per_batch"])
                == ("ivmbench.model-inventory/1", ENGINE, "tpc-di/standard", 49), "Wrong pinned model inventory")
        items: dict[str, tuple[str, str]] = {}
        names = set()
        for model in spec["models"]:
            mid, name, layer = (model[k] for k in ("model_id", "model_name", "layer"))
            require(isinstance(name, str) and re.fullmatch(r"[a-z][a-z0-9_]*", name)
                    and mid == f"model.tpcdi.{name}" and mid not in items and name not in names,
                    "Invalid or duplicate inventory model")
            items[mid] = (name, layer)
            names.add(name)
        require(len(items) == 49 and Counter(layer for _, layer in items.values())
                == {"bronze": 17, "silver": 14, "gold": 18}, "Incomplete pinned model inventory")
        return cls(items)


class SnapshotAnalyzer:
    """Turns the exact paired Parquet into report.json, refusing anything incomplete or incomparable."""

    def __init__(self, comparison: Comparison, inventory: ModelInventory) -> None:
        self.comparison = comparison
        self.inventory = inventory.models

    def _run_evidence(self, row: dict[str, Any], role: str) -> tuple[dict[str, Any], dict[str, Any]]:
        c = self.comparison
        sha = c.sha(role)
        require((row["comparison_id"], row["execution_id"], row["execution_order"], row["commit_sha"])
                == (c.id, c.execution_id(role), ROLES.index(role) + 1, sha),
                "Wrong measured execution identity or order")
        require((row["source_repo"], row["benchmark_repo"], row["benchmark_commit_sha"], row["renderer_commit_sha"])
                == (SOURCE_REPO, c.benchmark.repository, c.benchmark.commit, c.renderer.commit),
                "Source, benchmark or renderer provenance mismatch")
        url = f"https://github.com/{SOURCE_REPO}/actions/runs/{c.run_id}"
        require(row["run_id"] == c.run_id and row["run_attempt"] == c.attempt
                and row["run_url"] in (url, f"{url}/attempts/{c.attempt}"), "Workflow attempt mismatch")
        require((row["mode"], row["workload"], row["scale_factor"]) == ("paired", c.workload, c.scale_factor)
                and exact_mix(json_object(row["batch_insert_pct_json"])), "Wrong workload or batch mix")
        require(isinstance(row["started_at"], datetime) and isinstance(row["finished_at"], datetime)
                and row["started_at"] <= row["finished_at"], "Invalid measured execution window")

        inputs = json_object(row["input_manifest_json"])
        pins = json_object(row["source_pins_json"])
        hashes = json_object(row["artifact_hashes_json"])
        config = json_object(row["engine_config_json"])
        require(row["input_id"] == evidence_id(row["input_manifest_json"]), "Prepared input digest mismatch")
        require(row["config_id"] == evidence_id(row["engine_config_json"]), "Engine configuration digest mismatch")
        repos = json_object(row["source_pin_repos_json"])
        require(repos.keys() <= pins.keys() and all(matches(PIN_REPO, v) for v in repos.values()),
                "Invalid source pin repositories")
        protocol = json_object(row["protocol_json"])
        versions = json_object(row["engine_versions_json"])
        mode, status = row["validation_mode"], row["validation_status"]

        require(all(matches(DIGEST, row[k]) for k in ("input_id", "config_id"))
                and (inputs["workload"], inputs["scale_factor"], inputs["generator"])
                == ("standard", c.scale_factor, "digen")
                and matches(SHA, inputs["generator_revision"])
                and exact_mix(inputs["batch_insert_pct"])
                and type(inputs["delta_table_count"]) is int and inputs["delta_table_count"] > 0
                and matches(DIGEST, inputs["manifest_sha256"]), "Invalid prepared input evidence")
        require({"openivm_spark", "openivm", "lpts", "duckdb", "tpcdi_generator"} <= pins.keys()
                and all(matches(SHA, pin) for pin in pins.values()) and pins["openivm_spark"] == sha
                and pins["tpcdi_generator"] == inputs["generator_revision"], "Invalid source pins")
        require({"spark_openivm_jar", "native_bundle", "runtime_image"} <= hashes.keys()
                and all(matches(DIGEST, h) for h in hashes.values()), "Invalid artifact hashes")
        require((versions["spark"], versions["scala"], versions["delta"]) == ("4.1.0", "2.13.17", "4.2.0")
                and matches(JAVA_21, versions["java"]), "Invalid Spark runtime versions")
        require(all(isinstance(v, (str, bool)) or is_number(v) for k, v in config.items() if k != "batches"),
                "Invalid engine configuration")
        threads = config["dbt_threads"]
        require(type(threads) is int and threads == DBT_THREADS,
                unsupported("dbt_threads", threads, DBT_THREADS, c.tooling_sha))
        require(requested_batches(declared_batches(config)),
                "The executions did not run the batches the manifest declares")
        require(type(config.get("delta_merge_materialize_source")) is str
                and type(config.get("delta_merge_fail_source_cached")) is bool,
                "Missing effective Delta MERGE settings")
        require((mode, status) in {("disabled", "not_run"), ("digest", "passed"), ("exact", "passed")}
                and config["openivm_validate"] is (mode != "disabled"), "Invalid parity status")
        warm = protocol["warmup"]
        require(warm["performed"] is True and warm["measured"] is False and warm["engine"] == "spark"
                and type(protocol["measured_passes"]) is int and protocol["measured_passes"] == 1
                and protocol["order"] == list(ROLES) and protocol["same_machine"] is True
                and protocol["state"] == "fresh_per_execution", "Invalid measured protocol")
        seconds(warm["duration_s"])
        job = row["job_url"]
        require(job is None or re.fullmatch(re.escape(url) + r"/job/[1-9][0-9]*", job), "Invalid job URL")
        require(isinstance(row["runner"], str) and 0 < len(row["runner"]) <= 255, "Missing runner identity")

        shared = {
            "input_id": row["input_id"], "config_id": row["config_id"], "inputs": inputs,
            "config": config, "protocol": protocol, "versions": versions, "runner": row["runner"],
            "validation_mode": mode, "validation_status": status, "job_url": job,
        }
        return {"sha": sha, "execution_id": row["execution_id"],
                "source_pins": pins, "source_repos": repos, "artifact_hashes": hashes}, shared

    def measurements(self, db: Any, meta: dict[str, str],
                     runs: dict[str, dict[str, Any]]) -> tuple[dict[str, Any], dict[str, dict[int, float]]]:
        """The same evidence checks apply to current and retained pairs, even without a separate manifest."""
        c, expected = self.comparison, self.inventory
        require(meta.get("ivmbench.comparison_id") == c.id and meta.get("workload") == c.workload,
                "Wrong Parquet comparison identity or workload")
        counts = dict(db.execute("SELECT section, count(*) FROM snapshot GROUP BY section").fetchall())
        claimed = json_object(meta["section_rows"])
        require(set(counts) <= SECTIONS and all(type(v) is int and v >= 0 for v in claimed.values())
                and counts == {k: v for k, v in claimed.items() if v}
                and counts.get("run") == 2 and counts.get("engine_batch") == 2 * len(BATCHES)
                and counts.get("model") == 2 * len(BATCHES) * len(expected), "Wrong section coverage")

        for section, role, eid, sha, engine, batch in db.execute("""
            SELECT DISTINCT section, comparison_role, execution_id, commit_sha, engine, batch FROM snapshot
        """).fetchall():
            require(role in ROLES and eid == c.execution_id(role) and sha == c.sha(role),
                    "Row belongs to the wrong execution")
            if section in ("run", "log"):
                require(engine in (None, ENGINE) and (batch is None or section == "log" and batch in BATCHES),
                        "Invalid run or log scope")
            else:
                require(engine == ENGINE and (batch is None or batch in BATCHES), "Wrong engine/batch")
            if section in ("engine_batch", "model"):
                require(batch in BATCHES, "Missing measured batch")

        report: dict[str, Any] = {}
        common: dict[str, dict[str, Any]] = {}
        for role, row in runs.items():
            report[role], common[role] = self._run_evidence(row, role)
        require(runs["main"]["finished_at"] <= runs["pr"]["started_at"], "Overlapping measured runs")
        # Canonical JSON keeps Python from treating true as equal to 1.
        require(canonical_json(common["main"]) == canonical_json(common["pr"]),
                "Prepared inputs, configuration or protocol differ")
        shared = common["main"]
        for key in ("runner", "job_url", "input_id", "config_id", "validation_mode", "validation_status"):
            report[key] = shared[key]
        config = shared["config"]
        report["delta_merge"] = {"materialize_source": config["delta_merge_materialize_source"],
                                 "fail_source_cached": config["delta_merge_fail_source_cached"]}
        batches: dict[str, dict[int, float]] = {role: {} for role in ROLES}
        models: dict[str, set[tuple[int, str]]] = {role: set() for role in ROLES}
        for role, batch, status, duration, total, failed, skipped in db.execute("""
            SELECT comparison_role, batch, status, duration_s, models_total, models_failed, models_skipped
            FROM snapshot WHERE section='engine_batch'
        """).fetchall():
            require(batch not in batches[role] and (status, total, failed, skipped)
                    == ("succeeded", len(expected), 0, 0), "Duplicate or unsuccessful engine batch")
            batches[role][batch] = seconds(duration)
        for role, batch, mid, name, layer, kind, status, duration in db.execute("""
            SELECT comparison_role, batch, model_id, model_name, layer, resource_type, status, execution_time_s
            FROM snapshot WHERE section='model'
        """).fetchall():
            key = batch, mid
            require(key not in models[role] and mid in expected and name == expected[mid][0]
                    and (layer is None or layer == expected[mid][1])
                    and kind == "model" and status == "success", "Unexpected, duplicate or failed model")
            seconds(duration)
            models[role].add(key)
        keys = {(b, mid) for b in BATCHES for mid in expected}
        require(all(set(batches[role]) == set(BATCHES) and models[role] == keys for role in ROLES),
                "Missing or unexpected exact model/batch identities")
        return report, batches

    def analyze(self, parquet: Path, manifest_path: Path, *, ci: bool = False) -> dict[str, Any]:
        import duckdb

        c = self.comparison
        expected = self.inventory
        manifest = read_json_object(manifest_path)
        path = parquet.resolve(strict=True)
        require(path.is_file() and not any(ch in str(path) for ch in "*?[]"),
                "Expected one local Parquet file, not a pattern")
        original = file_identity(path)
        digest, size = file_sha256(path)
        require(manifest["schema"] == "ivmbench.paired-manifest/1" and manifest["comparison_id"] == c.id
                and manifest["benchmark_commit_sha"] == c.benchmark.commit
                and manifest["parquet"] == c.parquet_name
                and manifest["parquet_sha256"] == "sha256:" + digest
                and type(manifest["parquet_bytes"]) is int and manifest["parquet_bytes"] == size,
                "Manifest does not describe the supplied snapshot")
        ran = declared_batches(manifest)
        require(requested_batches(ran), unsupported("batches", ran, list(BATCHES), c.tooling_sha))

        report: dict[str, Any] = {
            "comparison_id": c.id, "origin": c.origin, "scale_factor": c.scale_factor, "workload": c.workload,
            "parquet_sha256": digest, "parquet_bytes": size, "run_id": c.run_id, "run_attempt": c.attempt,
            "pr_number": c.pr_number, "bench_sha": c.benchmark.commit, "site_sha": c.renderer.commit,
            "tooling_sha": c.tooling_sha,
        }
        with duckdb.connect(":memory:") as db:
            meta, runs = paired_runs(db, path, ci=ci)
            pair, batches = self.measurements(db, meta, runs)
            report.update(pair)
            if ci:
                require(is_pr_measurement(runs) and runs["main"]["workflow"] == "ivm-bench"
                        and runs["pr"]["pr_number"] == c.pr_number,
                        "Not the expected main/PR workflow measurement")
                report.update(main_started_at=utc_start(runs["main"]), history_cohort=cohort(runs))
            for key in ("input_id", "config_id", "validation_mode", "validation_status"):
                require(manifest[key] == report[key], f"Manifest {key} mismatch")

            db.execute("""
                CREATE TEMP TABLE matched AS
                SELECT a.batch, a.model_id, a.execution_time_s AS main_s, b.execution_time_s AS pr_s
                FROM snapshot a JOIN snapshot b USING (engine, batch, model_id)
                WHERE a.section = 'model' AND b.section = 'model' AND a.engine = ?
                  AND a.execution_id = ? AND b.execution_id = ?
            """, [ENGINE, report["main"]["execution_id"], report["pr"]["execution_id"]])
            queries = [dict(batch=b, model_id=mid, **difference(main, pr, QUERY_FLOOR_S))
                       for b, mid, main, pr in db.execute("SELECT * FROM matched ORDER BY batch, model_id").fetchall()]
            mean = difference(*db.execute("SELECT avg(main_s), avg(pr_s) FROM matched").fetchone())
        require(original == file_identity(path), "Parquet changed during analysis")

        keys = {(b, mid) for b in BATCHES for mid in expected}
        legs = manifest["executions"]
        require(isinstance(legs, list) and len(legs) == 2, "Manifest needs two measured executions")
        totals = {}
        for role, leg in zip(ROLES, legs):
            elapsed = [batches[role][b] for b in BATCHES]
            # Sum the recorded batch decimals before applying a strict threshold.
            totals[role] = sum(Decimal(str(value)) for value in elapsed)
            require((leg["role"], leg["execution_id"], leg["commit_sha"])
                    == (role, report[role]["execution_id"], report[role]["sha"])
                    and isinstance(leg["batch_s"], list)
                    and all(is_number(x) for x in leg["batch_s"]) and leg["batch_s"] == elapsed
                    and math.isclose(seconds(leg["e2e_s"]), totals[role], rel_tol=5e-16, abs_tol=0),
                    "Manifest execution or timings mismatch")
        require(len(queries) == len(keys), "Incomplete exact timing join")
        verdicts = Counter(q["verdict"] for q in queries)
        report.update(
            e2e=difference(totals["main"], totals["pr"], E2E_FLOOR_S),
            batches=[dict(batch=b, insert_pct=INSERT_PCT[b], **difference(batches["main"][b], batches["pr"][b]))
                     for b in BATCHES],
            mean_query=mean,
            expected_queries=len(keys), matched_queries=len(queries),
            verdict_counts={key: verdicts[key] for key in LABELS},
            queries=queries, top_changes=sorted(queries, key=lambda q: -abs(q["delta_s"]))[:5],
        )
        json.dumps(report, allow_nan=False)
        return report
