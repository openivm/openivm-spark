"""Expected failures: the CLI prints their message and exits with their code."""


class IvmBenchError(Exception):
    def __init__(self, message: str, exit_code: int = 1) -> None:
        super().__init__(message)
        self.exit_code = exit_code


def require(condition: object, message: str) -> None:
    if not condition:
        raise IvmBenchError(message)
