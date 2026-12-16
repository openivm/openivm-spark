"""Commands: each module contributes one cohesive group through its register() extension point."""

from ivm_bench.cli import CommandRegistry
from ivm_bench.commands import local, measurement, publication, reporting


def registry() -> CommandRegistry:
    return (CommandRegistry("Compare an openivm-spark revision against main on the ivm-bench TPC-DI workload.")
            .extend(measurement)
            .extend(reporting)
            .extend(publication)
            .extend(local))
