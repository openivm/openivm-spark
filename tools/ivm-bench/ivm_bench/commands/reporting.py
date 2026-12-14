"""Turn a verified measurement into report.json, the review comment, and the genuine native site diff."""

import argparse
import contextlib
from collections.abc import Iterator

from ivm_bench.adapters.docker import Docker
from ivm_bench.adapters.http_server import ParquetServer
from ivm_bench.adapters.storage import SITE_ORIGIN, public_url, strong
from ivm_bench.cli import CommandRegistry, comparison_option, etag_option, log, main_option, snapshot_etag
from ivm_bench.context import RunLayout, Workspace
from ivm_bench.domain.comparison import Comparison
from ivm_bench.domain.documents import read_json_object, write_json
from ivm_bench.domain.errors import IvmBenchError, require
from ivm_bench.services import engine
from ivm_bench.services.analysis import ModelInventory, SnapshotAnalyzer
from ivm_bench.services.export import SiteExporter, require_cors
from ivm_bench.services.markdown import COMMENT_LIMIT, CommentRenderer, ReportLinks

INVENTORY = "tools/spark-openivm-model-inventory.json"


def report(workspace: Workspace, comparison: Comparison, layout: RunLayout) -> None:
    """Validate the snapshot and compute every timing change; slow results are reported, never failed."""
    bench = workspace.checkout(comparison.benchmark)
    analyzer = SnapshotAnalyzer(comparison, ModelInventory.load(bench / INVENTORY))
    try:
        result = analyzer.analyze(layout.parquet(comparison), layout.manifest)
    except (KeyError, TypeError, ValueError) as error:
        raise IvmBenchError(f"Malformed snapshot evidence ({type(error).__name__})") from None
    links = ReportLinks.public(comparison) if workspace.actions else ReportLinks.local(comparison)
    comment = CommentRenderer(links).render(result)
    require(len(comment.encode()) <= COMMENT_LIMIT, "The review comment exceeds GitHub's size limit")
    write_json(layout.report, result)
    layout.comment.write_text(comment, encoding="utf-8")
    log(f"report: {layout.report}")
    log(f"comment: {layout.comment}")


@contextlib.contextmanager
def served_snapshot(workspace: Workspace, comparison: Comparison, layout: RunLayout,
                    etag: str | None) -> Iterator[tuple[str, str]]:
    """CI renders the published blob at its published version; a local run serves its Parquet from disk."""
    if workspace.actions:
        require(strong(etag), "Rendering needs the published snapshot's ETag (IVM_BENCH_SNAPSHOT_ETAG)")
        assert etag is not None
        yield public_url(comparison.parquet_name), etag
        return
    require(etag is None, "Local replay reads disk, not a published blob; omit --etag and IVM_BENCH_SNAPSHOT_ETAG")
    with ParquetServer(layout.parquet(comparison)) as server:
        yield server.url, server.etag


def render(workspace: Workspace, comparison: Comparison, layout: RunLayout, etag: str | None) -> None:
    docker = Docker()
    with engine.exclusive(docker):
        engine.require_idle(docker)
        site = workspace.checkout(comparison.renderer)
        exporter = SiteExporter(docker, comparison.renderer_image, site)
        with served_snapshot(workspace, comparison, layout, etag) as (url, version):
            if workspace.actions:
                # The comment's live views load this same published blob from the public site.
                require_cors(url, SITE_ORIGIN, version)
            exports = exporter.export(comparison, read_json_object(layout.report), url, version, layout.exports)
    for png in exports:
        log(f"{png.role}: {layout.exports / f'{png.role}.png'} (sha256 {png.sha256[:12]}, receipt verified)")


class Report:
    name = "report"
    help = "validate the paired Parquet and write report.json plus the review comment"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)
        main_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        report(workspace, *workspace.load_comparison(args.comparison, args.main))
        return 0


class Render:
    name = "render"
    help = "export the native main-to-PR diff PNG through the pinned site's Export button"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        comparison_option(parser)
        main_option(parser)
        etag_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        render(workspace, *workspace.load_comparison(args.comparison, args.main), snapshot_etag(args, workspace))
        return 0


def register(registry: CommandRegistry) -> None:
    registry.register(Report()).register(Render())
