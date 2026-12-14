"""Subprocesses whose failures report the command, never its captured output."""

import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path

from ivm_bench.domain.errors import IvmBenchError


def run(argv: Sequence[str], *, cwd: Path | None = None, env: Mapping[str, str] | None = None,
        timeout: float | None = None, capture: bool = False, check: bool = True,
        text: str | None = None) -> subprocess.CompletedProcess[str]:
    """Run argv, optionally feeding text on stdin; captured output may hold credentials, so errors never echo it."""
    label = " ".join(argv[:2])
    try:
        result = subprocess.run(list(argv), cwd=cwd, env=None if env is None else dict(env), timeout=timeout,
                                text=True, input=text, stdin=subprocess.DEVNULL if text is None else None,
                                stdout=subprocess.PIPE if capture else None,
                                stderr=subprocess.PIPE if capture else None)
    except FileNotFoundError:
        raise IvmBenchError(f"{argv[0]} is not installed; run ivm-bench inside the openivm-spark devcontainer") from None
    except subprocess.TimeoutExpired:
        raise IvmBenchError(f"{label} timed out after {timeout:.0f} s") from None
    if check and result.returncode:
        raise IvmBenchError(f"{label} failed with exit code {result.returncode}", result.returncode)
    return result
