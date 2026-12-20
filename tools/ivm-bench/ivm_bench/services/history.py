"""Freeze the comparable earlier main executions for one verified SF100 pair."""

import statistics
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ivm_bench.adapters.storage import (HISTORY_LIMIT, JSON_MAGIC, PARQUET, PARQUET_LIMIT, PRODUCER, Blob,
                                        anonymous, canonical_etag, strong)
from ivm_bench.domain.comparison import Comparison, Pin, is_digest, is_sha, parse_comparison_id
from ivm_bench.domain.documents import canonical_json, file_sha256, json_object
from ivm_bench.domain.errors import IvmBenchError, require
from ivm_bench.domain.timing import seconds
from ivm_bench.services.analysis import ModelInventory, SnapshotAnalyzer, cohort, is_pr_measurement, paired_runs, utc_start
from ivm_bench.services.retention import RETENTION, owned

MIN_SAMPLES = 5


def bounds(values: list[float]) -> dict[str, float] | None:
    if len(values) < MIN_SAMPLES:
        return None
    mean = statistics.mean(values)
    radius = 2 * statistics.stdev(values)
    return dict(mean_s=mean, lower_s=max(0.0, mean - radius), upper_s=seconds(mean + radius))


def document(comparison: Comparison, report: dict[str, Any], samples: list[dict[str, Any]]) -> dict[str, Any]:
    require(comparison.origin == "github" and comparison.scale_factor == 100
            and report["comparison_id"] == comparison.id and report["main"]["sha"] == comparison.main_sha
            and report["pr"]["sha"] == comparison.head_sha and is_digest(report["parquet_sha256"]),
            "History requires the analysed SF100 CI pair")
    seen = set()
    for sample in samples:
        eid = sample["execution_id"]
        require(set(sample) == {"execution_id", "commit_sha", "started_at", "b1_s", "b2_s"}
                and eid.endswith(".main") and eid not in seen and eid != comparison.execution_id("main")
                and is_sha(sample["commit_sha"]), "Invalid or duplicate historical execution")
        parse_comparison_id(eid.removesuffix(".main"))
        seen.add(eid)
        start = sample["started_at"]
        require(utc_start({"started_at": datetime.strptime(start, "%Y-%m-%dT%H:%M:%S.%fZ")}) == start
                and start < report["main_started_at"], "History must precede the measured main leg")
    return dict(schema="openivm.spark-main-history/1", comparison_id=comparison.id,
                main_sha=comparison.main_sha, pr_sha=comparison.head_sha, parquet_sha256=report["parquet_sha256"],
                samples=sorted(samples, key=lambda s: (s["started_at"], s["execution_id"])),
                bounds={b: bounds([seconds(s[b + "_s"]) for s in samples]) for b in ("b1", "b2")})


def _observation(db: Any, path: Path, metadata: dict[str, str], comparison: Comparison, report: dict[str, Any],
                 inventory: ModelInventory) -> dict[str, Any] | None:
    meta, runs = paired_runs(db, path, ci=True)
    main, pr = runs["main"], runs["pr"]
    cid = f'{metadata["run_id"]}.{metadata["run_attempt"]}'
    require(meta["ivmbench.comparison_id"] == main["comparison_id"] == pr["comparison_id"] == cid
            and pr["commit_sha"] + ".parquet" == path.name, "Historical blob identity mismatch")
    if not is_pr_measurement(runs):
        return None
    started = utc_start(main)
    if started >= report["main_started_at"] or cohort(runs) != report["history_cohort"]:
        return None

    # Pins describe this pair, not today's build. Never check out or execute an archived revision.
    run_id, attempt = parse_comparison_id(cid)
    prior = replace(comparison, run_id=run_id, attempt=attempt, main_sha=main["commit_sha"], head_sha=pr["commit_sha"],
                    benchmark=Pin(comparison.benchmark.repository, main["benchmark_commit_sha"]),
                    renderer=Pin(comparison.renderer.repository, main["renderer_commit_sha"]),
                    tooling_sha=pr["commit_sha"], pr_number=pr["pr_number"])
    _, batches = SnapshotAnalyzer(prior, inventory).measurements(db, meta, runs)
    return dict(execution_id=prior.execution_id("main"), commit_sha=prior.main_sha, started_at=started,
                b1_s=batches["main"][1], b2_s=batches["main"][2])


def collect(container: Any, comparison: Comparison, report: dict[str, Any], inventory: ModelInventory) -> bytes:
    """List once, pin each read to the listed version, and never turn a read error into a smaller sample."""
    import duckdb
    from azure.core import MatchConditions

    samples: dict[str, dict[str, Any]] = {}
    cutoff = datetime.now(timezone.utc) - RETENTION
    with TemporaryDirectory() as work, duckdb.connect(":memory:", config={"threads": 1}) as db:
        for item in container.list_blobs(include=["metadata"]):
            if not PARQUET.fullmatch(item.name) or not owned(item.name, item.metadata) or item.last_modified < cutoff:
                continue
            meta = item.metadata
            if (meta["run_id"], meta["run_attempt"]) == (comparison.run_id, str(comparison.attempt)):
                continue
            etag = canonical_etag(item.etag)
            require(strong(etag) and 0 < item.size <= PARQUET_LIMIT, "Invalid listed historical snapshot")
            download = container.download_blob(item.name, etag=etag, match_condition=MatchConditions.IfNotModified)
            require(canonical_etag(download.properties.etag) == etag and download.properties.metadata == meta,
                    "Historical snapshot changed during collection")
            path = Path(work) / item.name
            with path.open("wb") as output:
                require(download.readinto(output) == item.size, "Truncated historical snapshot")
            if "sha256" in meta:
                require(meta["sha256"] == file_sha256(path)[0], "Historical snapshot digest mismatch")
            try:
                sample = _observation(db, path, meta, comparison, report, inventory)
            except IvmBenchError as error:
                raise IvmBenchError(f"Historical pair {item.name}: {error}") from None
            except (duckdb.Error, KeyError, TypeError, ValueError) as error:
                raise IvmBenchError(f"Malformed historical pair {item.name} ({type(error).__name__})") from None
            path.unlink()
            if sample is not None:
                require(samples.setdefault(sample["execution_id"], sample) == sample,
                        "Conflicting copies of one historical main execution")
    data = canonical_json(document(comparison, report, list(samples.values()))).encode()
    require(len(data) <= HISTORY_LIMIT, "Oversized main history")
    return data


def history_blob(comparison: Comparison, report: dict[str, Any], digest: str, data: bytes | None = None) -> Blob:
    require(is_digest(digest), "Missing or invalid history SHA-256")
    return Blob(comparison.history_name, digest, JSON_MAGIC, data=data,
                meta=dict(producer=PRODUCER, run_id=comparison.run_id, run_attempt=str(comparison.attempt),
                          pr_sha=comparison.head_sha, role="history", sha256=digest,
                          parquet_sha256=report["parquet_sha256"]))


def existing_digest(comparison: Comparison) -> str | None:
    """Retries use the frozen history even if a later listing would produce different samples."""
    with anonymous("HEAD", comparison.history_name) as response:
        if response.status == 404:
            return None
        digest = response.getheader("x-ms-meta-sha256")
        require(response.status == 200 and is_digest(digest), "Could not identify existing history")
        return digest


def verified_history(comparison: Comparison, report: dict[str, Any], digest: str) -> dict[str, Any]:
    blob = history_blob(comparison, report, digest)
    blob.verify_public()
    assert blob.data is not None
    try:
        parsed = json_object(blob.data.decode("utf-8"))
        expected = document(comparison, report, parsed["samples"])
    except (AttributeError, KeyError, TypeError, ValueError) as error:
        raise IvmBenchError(f"Invalid public main history ({type(error).__name__})") from None
    require(canonical_json(expected).encode() == blob.data, "History identity, order or limits disagree")
    return expected
