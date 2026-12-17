"""Publish the paired snapshot and native diff PNG, then prove anonymous readers see exactly them."""

import os
import subprocess
from pathlib import Path
from typing import Any

from ivm_bench.adapters.storage import (PARQUET_MAGIC, PNG_MAGIC, PRODUCER, Blob, StorageSettings, container_client,
                                        public_url, strong)
from ivm_bench.domain.comparison import Comparison
from ivm_bench.domain.documents import decode_json, file_sha256
from ivm_bench.domain.errors import IvmBenchError, require
from ivm_bench.services.export import verified_exports

PUBLISHER = "tools/dashboard-publish.mjs"
REFUSALS = {3: "a newer measurement is already published", 4: "the existing blob is not owned by this producer"}


def snapshot_blob(comparison: Comparison, sha256: str, size: int, etag: str | None) -> Blob:
    """The canonical public snapshot; later stages identify it by the analysed digest and size alone."""
    require(etag is None or strong(etag), "Invalid snapshot ETag")
    require(isinstance(sha256, str) and len(sha256) == 64 and type(size) is int and size > 0, "Invalid snapshot digest")
    return Blob(comparison.parquet_name, sha256, PARQUET_MAGIC, size, etag,
                {"producer": PRODUCER, "run_id": comparison.run_id, "run_attempt": str(comparison.attempt)})


class SnapshotPublisher:
    """Hands the Parquet to the pinned ivm-bench publisher, which conditionally owns the overwrite."""

    def __init__(self, bench: Path, settings: StorageSettings) -> None:
        self.bench = bench
        self.settings = settings

    def publish(self, comparison: Comparison, parquet: Path) -> Blob:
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
        blob = snapshot_blob(comparison, *file_sha256(parquet), receipt["etag"])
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


class ImagePublication:
    """The receipt-checked native diff of one comparison, bound to the published snapshot's ETag."""

    def __init__(self, comparison: Comparison, report: dict[str, Any], exports: Path, snapshot: Blob) -> None:
        require(report["comparison_id"] == comparison.id and report["pr"]["sha"] == comparison.head_sha
                and report["site_sha"] == comparison.renderer.commit and report["parquet_sha256"] == snapshot.sha256,
                "Wrong report identity")
        require(strong(snapshot.etag), "Invalid snapshot ETag")
        assert snapshot.etag is not None
        self.snapshot = snapshot
        self.images = [
            Blob(comparison.image_name(png.role), png.sha256, PNG_MAGIC, len(png.data), data=png.data,
                 meta=dict(producer=PRODUCER, run_id=comparison.run_id, run_attempt=str(comparison.attempt),
                           role=png.role, sha256=png.sha256, receipt_sha256=png.receipt_sha256))
            for png in verified_exports(exports, comparison, snapshot.sha256, snapshot.etag)
        ]

    def publish(self, settings: StorageSettings) -> None:
        """Write missing images once (immutable), accept an existing image only if identical, then recheck."""
        from azure.core.exceptions import ResourceExistsError, ResourceModifiedError
        from azure.storage.blob import ContentSettings

        self.snapshot.verify_public()
        missing = [image for image in self.images if not image.verify_public(allow_missing=True)]
        if missing:
            with container_client(settings) as container:
                for image in missing:
                    try:
                        container.upload_blob(image.name, image.data, overwrite=False, metadata=image.meta,
                                              content_settings=ContentSettings(content_type="image/png",
                                                                               cache_control="public, immutable"))
                    except (ResourceExistsError, ResourceModifiedError) as error:
                        if error.status_code not in (409, 412):
                            raise
            for image in missing:
                image.verify_public()
        self.snapshot.require_current()

    def verify(self) -> None:
        """Read-only proof that the snapshot and diff image are public and current."""
        self.snapshot.verify_public()
        for image in self.images:
            image.verify_public()
        self.snapshot.require_current()

    def describe(self) -> dict[str, str]:
        return {image.meta["role"]: image.url for image in self.images} | {"parquet": self.snapshot.url}
