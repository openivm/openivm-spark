"""Command plumbing: each command is a small object, and extensions register groups of them."""

import argparse
import sys
import traceback
from collections.abc import Sequence
from typing import Protocol

from ivm_bench.context import Workspace
from ivm_bench.domain.errors import Ineligible, IvmBenchError


class Command(Protocol):
    name: str
    help: str

    def configure(self, parser: argparse.ArgumentParser) -> None: ...

    def execute(self, args: argparse.Namespace, workspace: Workspace) -> int: ...


class CommandExtension(Protocol):
    def register(self, registry: "CommandRegistry") -> None: ...


class CommandRegistry:
    def __init__(self, description: str) -> None:
        self.description = description
        self._commands: dict[str, Command] = {}

    def register(self, command: Command) -> "CommandRegistry":
        if command.name in self._commands:
            raise ValueError(f"Duplicate ivm-bench command {command.name}")
        self._commands[command.name] = command
        return self

    def extend(self, extension: CommandExtension) -> "CommandRegistry":
        extension.register(self)
        return self

    def parser(self) -> argparse.ArgumentParser:
        common = argparse.ArgumentParser(add_help=False)
        common.add_argument("--debug", action="store_true", help="show tracebacks for unexpected errors")
        parser = argparse.ArgumentParser(prog="ivm-bench", description=self.description)
        commands = parser.add_subparsers(dest="command", required=True, metavar="<command>")
        for command in self._commands.values():
            sub = commands.add_parser(command.name, help=command.help, description=command.help, parents=[common])
            command.configure(sub)
            sub.set_defaults(handler=command)
        return parser

    def run(self, argv: Sequence[str]) -> int:
        args = self.parser().parse_args(argv)
        workspace: Workspace | None = None
        try:
            workspace = Workspace.discover()
            return args.handler.execute(args, workspace)
        except IvmBenchError as error:
            print(f"[ivm-bench] error: {error}", file=sys.stderr)
            if isinstance(error, Ineligible) and workspace is not None and workspace.actions:
                # Later stages must not act for a PR that is no longer current; delivery reads this and skips.
                workspace.actions.output("eligible", "false")
            return error.exit_code
        except KeyboardInterrupt:
            return 130
        except Exception as error:  # noqa: BLE001 - a CLI boundary: never dump captured data by default
            if args.debug:
                traceback.print_exc()
            print(f"[ivm-bench] unexpected {type(error).__name__}; rerun with --debug for details", file=sys.stderr)
            return 1


def log(message: str) -> None:
    print(f"[ivm-bench] {message}", flush=True)


def comparison_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--comparison", metavar="RUN.ATTEMPT",
                        help="comparison to use (default: IVM_BENCH_COMPARISON)")


def main_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--main", metavar="SHA", help="main commit to compare (default: IVM_BENCH_MAIN_SHA, "
                        "or main's current head when run locally)")


def scale_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--scale-factor", type=int, choices=(10, 100),
                        help="TPC-DI scale factor (default: IVM_BENCH_SCALE_FACTOR, else 10)")


def etag_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--etag", help="ETag of the published snapshot (default: IVM_BENCH_SNAPSHOT_ETAG)")


def snapshot_etag(args: argparse.Namespace, workspace: Workspace) -> str | None:
    return args.etag or workspace.env.get("IVM_BENCH_SNAPSHOT_ETAG")
