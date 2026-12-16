"""The developer entry point: one real paired comparison on this machine, written only to local disk."""

import argparse

from ivm_bench.cli import CommandRegistry, log, main_option, scale_option
from ivm_bench.commands.measurement import measure, plan
from ivm_bench.commands.reporting import render, report
from ivm_bench.context import Workspace
from ivm_bench.domain.errors import require


class Run:
    name = "run"
    help = "measure main against your pushed HEAD, then write the report and native diff PNG under target/ivm-bench"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        main_option(parser)
        scale_option(parser)

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int:
        require(not workspace.actions, "CI runs each stage separately; use run on your own machine")
        comparison = plan(workspace, args.main, args.scale_factor)
        log(f"comparison {comparison.id}: SF{comparison.scale_factor} main {comparison.main_sha} "
            f"vs {comparison.head_sha}")
        layout = measure(workspace, comparison)
        report(workspace, comparison, layout)
        render(workspace, comparison, layout, None)
        log(f"done: open {layout.comment} and {layout.exports}")
        return 0


def register(registry: CommandRegistry) -> None:
    registry.register(Run())
