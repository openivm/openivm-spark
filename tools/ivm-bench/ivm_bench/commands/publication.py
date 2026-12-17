"""Credentialed CI stages: publish the snapshot and images, deliver the comment, expire old artifacts.

Each stage treats downloaded artifacts as data and re-derives every identity from the trusted Actions context.
"""

import argparse
import hashlib

from ivm_bench.adapters.storage import StorageSettings, container_client
from ivm_bench.cli import CommandRegistry, comparison_option, etag_option, log, main_option, snapshot_etag
from ivm_bench.commands.measurement import require_current
from ivm_bench.context import RunLayout, Workspace
from ivm_bench.domain.comparison import Comparison
from ivm_bench.domain.documents import canonical_json, file_sha256
from ivm_bench.domain.errors import require
from ivm_bench.services import history
from ivm_bench.services.analysis import INVENTORY, ModelInventory
from ivm_bench.services.delivery import CommentDelivery
from ivm_bench.services.markdown import CommentRenderer, ReportLinks
from ivm_bench.services.publication import ImagePublication, SnapshotPublisher, publish_immutable, snapshot_blob
from ivm_bench.services.retention import RetentionPolicy


def published_images(args: argparse.Namespace, workspace: Workspace) -> tuple[Comparison, RunLayout, ImagePublication]:
    comparison, layout = workspace.load_comparison(args.comparison, args.main)
    report = workspace.load_report(layout)
    snapshot = snapshot_blob(comparison, report["parquet_sha256"], report["parquet_bytes"],
                             snapshot_etag(args, workspace))
    return comparison, layout, ImagePublication(comparison, report, layout.exports, snapshot, workspace.history_digest())


class PublishSnapshot:
    name = "publish-snapshot"
    help = "publish the analysed paired Parquet and its immutable main history, then verify both anonymously"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)
        main_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        actions = workspace.ci(self.name)
        settings = StorageSettings.from_environment()
        comparison, layout = workspace.load_comparison(args.comparison, args.main)
        report = workspace.load_report(layout)
        parquet = layout.parquet(comparison)
        digest, size = file_sha256(parquet)
        require((report["comparison_id"], report["parquet_sha256"], report["parquet_bytes"])
                == (comparison.id, digest, size), "Only the analysed snapshot may be published")
        require_current(workspace)
        history_sha = history.existing_digest(comparison)
        if history_sha is None:
            bench = workspace.checkout(comparison.benchmark)
            inventory = ModelInventory.load(bench / INVENTORY)
            # Collect before replacing the SHA-named blob: it may still hold a different earlier execution.
            with container_client(settings) as container:
                data = history.collect(container, comparison, report, inventory)
            history_sha = hashlib.sha256(data).hexdigest()
            require_current(workspace)
            blob = SnapshotPublisher(bench, settings).publish(comparison, parquet)
            require(blob.sha256 == digest, "Paired snapshot changed during publication")
            require_current(workspace)
            blob.require_current()
            publish_immutable([history.history_blob(comparison, report, history_sha, data)], settings)
        else:
            blob = snapshot_blob(comparison, digest, size, None)
            blob.verify_public()
            history.verified_history(comparison, report, history_sha)
        require_current(workspace)
        blob.require_current()
        assert blob.etag is not None
        actions.output("etag", blob.etag)
        actions.output("history_sha256", history_sha)
        log(f"published {blob.url} ({blob.etag})")
        return 0


class PublishImages:
    name = "publish-images"
    help = "publish the receipt-checked native diff PNG as an immutable, attempt-specific blob"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)
        main_option(parser)
        etag_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        workspace.ci(self.name)
        settings = StorageSettings.from_environment()
        _, _, images = published_images(args, workspace)
        require_current(workspace)
        images.publish(settings)
        for role, url in images.describe().items():
            log(f"{role}: {url}")
        return 0


class Comment:
    name = "comment"
    help = "re-verify public artifacts, then append a report or verify an identical already-delivered attempt"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)
        main_option(parser)
        etag_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        actions = workspace.ci(self.name)
        comparison, layout, images = published_images(args, workspace)
        evidence = images.verify()
        links = ReportLinks.public(comparison, images.history_sha256)
        body = CommentRenderer(links).render(images.report, evidence)
        url, saved = CommentDelivery.of(workspace.github(), actions).deliver(body, comparison.attempt)
        layout.comment.write_text(saved, encoding="utf-8")
        (layout.report_dir / "history.json").write_bytes(canonical_json(evidence).encode())
        log(f"report comment: {url}")
        return 0


class Retention:
    name = "retention"
    help = "list (or with --apply delete) this producer's blobs older than 30 days"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--apply", action="store_true", help="delete them; without it nothing is changed")

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        require(not workspace.actions or workspace.actions.event_name != "pull_request",
                "Retention never runs for pull requests")
        expired = RetentionPolicy(StorageSettings.from_environment()).apply(dry_run=not args.apply)
        for name in expired:
            log(f"{'deleted' if args.apply else 'expired'} {name}")
        log(f"{len(expired)} blob(s) {'deleted' if args.apply else 'would be deleted with --apply'}")
        return 0


def register(registry: CommandRegistry) -> None:
    for command in (PublishSnapshot(), PublishImages(), Comment(), Retention()):
        registry.register(command)
