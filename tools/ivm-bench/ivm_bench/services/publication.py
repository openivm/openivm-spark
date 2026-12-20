"""Publish the pair, frozen history and native diff, then verify them as an anonymous reader."""

import os
import subprocess
from pathlib import Path
from typing import Any

from ivm_bench.adapters.storage import (PARQUET_LIMIT, PARQUET_MAGIC, PNG_MAGIC, PRODUCER, Blob, StorageSettings,
                                        anonymous, container_client, public_url, strong)
from ivm_bench.domain.comparison import Comparison, is_digest
from ivm_bench.domain.documents import decode_json, file_sha256
from ivm_bench.domain.errors import IvmBenchError, require
from ivm_bench.services.export import verified_exports
from ivm_bench.services.history import verified_history

PUBLISHER = "tools/dashboard-publish.mjs"
REFUSALS = {3: "a newer measurement is already published", 4: "the existing blob is not owned by this producer"}


def snapshot_blob(comparison: Comparison, sha256: str, size: int, etag: str | None) -> Blob:
    """The canonical public snapshot; later stages identify it by the analysed digest and size alone."""
    require(etag is None or strong(etag), "Invalid snapshot ETag")
    require(is_digest(sha256) and type(size) is int and 0 < size <= PARQUET_LIMIT, "Invalid snapshot digest or size")
    return Blob(comparison.parquet_name, sha256, PARQUET_MAGIC, size, etag,
                {"producer": PRODUCER, "run_id": comparison.run_id, "run_attempt": str(comparison.attempt)})


class SnapshotPublisher:
    """Hands the Parquet to the pinned ivm-bench publisher, which conditionally owns the overwrite."""

    def __init__(self, bench: Path, settings: StorageSettings) -> None:
        self.bench = bench
        self.settings = settings

    def publish(self, comparison: Comparison, parquet: Path, blob: Blob) -> Blob:
        require((blob.sha256, blob.size) == file_sha256(parquet), "Paired snapshot changed during publication")
        # The previous upload may have succeeded even if the job never received its receipt.
        with anonymous("HEAD", blob.name) as response:
            require(response.status in (200, 404), "Could not inspect existing paired snapshot")
            if response.status == 200 and all(response.getheader("x-ms-meta-" + k) == v for k, v in blob.meta.items()):
                blob.etag = response.getheader("ETag")
                require(strong(blob.etag), "Invalid existing snapshot ETag")
                blob.verify_public()
                return blob
        tools = self.bench / "tools"
        subprocess_env = {"PATH": os.environ["PATH"], "HOME": os.environ.get("HOME", "/tmp"),
                          "npm_config_update_notifier": "false"}
        # Install the publisher's locked dependencies with lifecycle scripts disabled and no credentials in scope.
        installed = self._node(["npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund"], tools, subprocess_env, 600)
        require(installed.returncode == 0, f"npm ci for the pinned publisher failed ({installed.returncode})")
        env = {"PATH": os.environ["PATH"], "PAIRED_RUN_ID": comparison.run_id, "PAIRED_RUN_ATTEMPT": str(comparison.attempt),
               **self.settings.environment()}
        result = self._node(["node", str(self.bench / PUBLISHER), "paired", str(parquet.resolve(strict=True)),
                             comparison.parquet_name], self.bench, env, 300)
        if result.returncode:
            reason = REFUSALS.get(result.returncode, "upload refused or failed")
            raise IvmBenchError(f"Paired publisher failed ({result.returncode}): {reason}", result.returncode)
        try:
            receipt = decode_json(result.stdout)
        except IvmBenchError:
            raise IvmBenchError("Publisher did not print a JSON receipt") from None
        require(isinstance(receipt, dict) and receipt.get("status") == "uploaded"
                and receipt.get("blob") == comparison.parquet_name
                and receipt.get("url") == public_url(comparison.parquet_name),
                "Publisher did not confirm the requested canonical snapshot")
        require(strong(receipt.get("etag")), "Publisher did not return a strong ETag for its conditional write")
        blob.etag = receipt["etag"]
        blob.verify_public()
        return blob

    @staticmethod
    def _node(argv: list[str], cwd: Path, env: dict[str, str], timeout: int) -> subprocess.CompletedProcess[str]:
        # Output may echo storage configuration: capture it and report only exit codes.
        try:
            return subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout,
                                  stdin=subprocess.DEVNULL, check=False)
        except subprocess.TimeoutExpired:
            raise IvmBenchError(f"{argv[0]} {argv[1]} timed out") from None


def publish_immutable(blobs: list[Blob], settings: StorageSettings) -> None:
    """Create once; a concurrent winner or an existing object must have exactly the intended identity and bytes."""
    from azure.core.exceptions import ResourceExistsError, ResourceModifiedError
    from azure.storage.blob import ContentSettings

    missing = [blob for blob in blobs if not blob.verify_public(allow_missing=True)]
    if missing:
        with container_client(settings) as container:
            for blob in missing:
                try:
                    container.upload_blob(blob.name, blob.data, overwrite=False, metadata=blob.meta,
                                          content_settings=ContentSettings(content_type=blob.content_type,
                                                                           cache_control="public, immutable"))
                except (ResourceExistsError, ResourceModifiedError) as error:
                    if error.status_code not in (409, 412):
                        raise
        for blob in missing:
            blob.verify_public()


class ImagePublication:
    """The receipt-checked native diff of one comparison, bound to the published snapshot's ETag."""

    def __init__(self, comparison: Comparison, report: dict[str, Any], exports: Path, snapshot: Blob,
                 history_sha256: str) -> None:
        require(report["comparison_id"] == comparison.id and report["pr"]["sha"] == comparison.head_sha
                and report["site_sha"] == comparison.renderer.commit and report["parquet_sha256"] == snapshot.sha256,
                "Wrong report identity")
        require(strong(snapshot.etag), "Invalid snapshot ETag")
        assert snapshot.etag is not None
        self.comparison = comparison
        self.report = report
        self.snapshot = snapshot
        self.history_sha256 = history_sha256
        self.images = [
            Blob(comparison.image_name(png.role), png.sha256, PNG_MAGIC, len(png.data), data=png.data,
                 meta=dict(producer=PRODUCER, run_id=comparison.run_id, run_attempt=str(comparison.attempt),
                           role=png.role, sha256=png.sha256, receipt_sha256=png.receipt_sha256,
                           history_sha256=history_sha256))
            for png in verified_exports(exports, comparison, snapshot.sha256, snapshot.etag, history_sha256)
        ]

    def publish(self, settings: StorageSettings) -> None:
        self.snapshot.verify_public()
        verified_history(self.comparison, self.report, self.history_sha256)
        self.snapshot.require_current()
        publish_immutable(self.images, settings)
        self.snapshot.require_current()

    def verify(self) -> dict[str, Any]:
        """Return only the history verified alongside the public pair and receipt-bound diff."""
        self.snapshot.verify_public()
        for image in self.images:
            image.verify_public()
        history = verified_history(self.comparison, self.report, self.history_sha256)
        self.snapshot.require_current()
        return history

    def describe(self) -> dict[str, str]:
        return {image.meta["role"]: image.url for image in self.images} | {
            "parquet": self.snapshot.url, "history": public_url(self.comparison.history_name)}
