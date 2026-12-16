"""Read-only Git checkouts of exact commits."""

import os
import shutil
from pathlib import Path

from ivm_bench.adapters import process
from ivm_bench.domain.comparison import Pin, is_sha
from ivm_bench.domain.errors import IvmBenchError, require

# Checkouts are created by other users in containers; trust them for read-only queries.
SAFE = {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "safe.directory", "GIT_CONFIG_VALUE_0": "*",
        "GIT_TERMINAL_PROMPT": "0"}


class Git:
    def __init__(self, path: Path) -> None:
        self.path = path

    def _run(self, *args: str, capture: bool = True, timeout: float = 120) -> str:
        result = process.run(["git", "-C", str(self.path), *args], env={**os.environ, **SAFE},
                             capture=capture, timeout=timeout)
        return result.stdout.strip() if capture else ""

    def head(self) -> str:
        sha = self._run("rev-parse", "HEAD")
        require(is_sha(sha), f"{self.path.name} has no checked-out commit")
        return sha

    def is_clean(self) -> bool:
        return self._run("status", "--porcelain", "--untracked-files=all") == ""

    def _intact(self, commit: str) -> bool:
        """An interrupted fetch leaves an unborn or broken repository; treat it as stale, never fatal."""
        try:
            return self.head() == commit and self.is_clean()
        except IvmBenchError:
            return False

    def remote_branch(self, url: str, branch: str) -> str:
        line = self._run("ls-remote", "--", url, f"refs/heads/{branch}", timeout=60)
        sha = line.split("\t", 1)[0]
        require(is_sha(sha), f"Cannot resolve {branch} at {url}")
        return sha

    @classmethod
    def checkout(cls, pin: Pin, path: Path) -> "Git":
        """A shallow, detached, clean checkout of exactly pin.commit, reused when still intact."""
        repo = cls(path)
        if (path / ".git").is_dir() and repo._intact(pin.commit):
            return repo
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True)
        repo._run("init", "--quiet")
        repo._run("fetch", "--quiet", "--depth", "1", "--no-tags", f"{pin.url}.git", pin.commit,
                  capture=False, timeout=900)
        repo._run("checkout", "--quiet", "--detach", "FETCH_HEAD")
        require(repo.head() == pin.commit, f"{pin.repository} checkout is not {pin.commit}")
        return repo
