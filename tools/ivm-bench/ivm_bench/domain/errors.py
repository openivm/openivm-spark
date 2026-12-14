"""Expected failures: the CLI prints their message and exits with their code."""

BUSY = 75  # Another ivm-bench command holds this Docker engine; the busy caller changed nothing.


class IvmBenchError(Exception):
    def __init__(self, message: str, exit_code: int = 1) -> None:
        super().__init__(message)
        self.exit_code = exit_code


def require(condition: object, message: str) -> None:
    if not condition:
        raise IvmBenchError(message)


class Ineligible(IvmBenchError):
    """The PR or this attempt is no longer current: later stages must not act, and delivery is skipped."""


def require_eligible(condition: object, message: str) -> None:
    if not condition:
        raise Ineligible(message)
