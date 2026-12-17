"""Credentialed CI stages: publish the snapshot and images, deliver the comment, expire old artifacts.

Each stage treats downloaded artifacts as data and re-derives every identity from the trusted Actions context.
"""

import argparse

from ivm_bench.adapters.storage import StorageSettings
from ivm_bench.cli import CommandRegistry, comparison_option, etag_option, log, main_option, snapshot_etag
from ivm_bench.commands.measurement import require_current
from ivm_bench.context import RunLayout, Workspace
from ivm_bench.domain.comparison import Comparison
from ivm_bench.domain.documents import file_sha256, read_bounded, read_json_object
from ivm_bench.domain.errors import require
from ivm_bench.services.delivery import CommentDelivery
from ivm_bench.services.markdown import COMMENT_LIMIT
from ivm_bench.services.publication import ImagePublication, SnapshotPublisher, snapshot_blob
from ivm_bench.services.retention import RetentionPolicy


def published_images(args: argparse.Namespace, workspace: Workspace) -> tuple[Comparison, RunLayout, ImagePublication]:
    comparison, layout = workspace.load_comparison(args.comparison, args.main)
    report = read_json_object(layout.report)
    snapshot = snapshot_blob(comparison, report["parquet_sha256"], report["parquet_bytes"],
                             snapshot_etag(args, workspace))
    return comparison, layout, ImagePublication(comparison, report, layout.exports, snapshot)


class PublishSnapshot:
    name = "publish-snapshot"
    help = "conditionally publish the analysed paired Parquet and verify what anonymous readers receive"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)
        main_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        actions = workspace.ci(self.name)
        settings = StorageSettings.from_environment()
        comparison, layout = workspace.load_comparison(args.comparison, args.main)
        report = read_json_object(layout.report)
        parquet = layout.parquet(comparison)
        digest, size = file_sha256(parquet)
        require((report["comparison_id"], report["parquet_sha256"], report["parquet_bytes"])
                == (comparison.id, digest, size), "Only the analysed snapshot may be published")
        require_current(workspace)
        bench = workspace.checkout(comparison.benchmark)
        blob = SnapshotPublisher(bench, settings).publish(comparison, parquet)
        assert blob.etag is not None
        actions.output("etag", blob.etag)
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
        images.verify()
        body = read_bounded(layout.comment, COMMENT_LIMIT).decode("utf-8")
        url = CommentDelivery.of(workspace.github(), actions).deliver(body, comparison.attempt)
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
