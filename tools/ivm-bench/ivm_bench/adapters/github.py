"""GitHub REST calls for one repository through the gh CLI, which owns authentication.

gh reads GH_TOKEN or GITHUB_TOKEN in CI and its own login locally; errors carry the HTTP status, never a body.
"""

import json
import re
from collections.abc import Mapping
from typing import Any

from ivm_bench.adapters import process
from ivm_bench.domain.comparison import Pin, SOURCE_REPO, is_sha
from ivm_bench.domain.errors import IvmBenchError, require

API_VERSION = "X-GitHub-Api-Version: 2022-11-28"
STATUS = re.compile(r"\(HTTP (\d{3})\)")


class GitHubApi:
    def __init__(self, env: Mapping[str, str], repository: str = SOURCE_REPO) -> None:
        self.env = {**env, "GH_PROMPT_DISABLED": "1", "GH_NO_UPDATE_NOTIFIER": "1"}
        self.repository = repository

    def _gh(self, method: str, endpoint: str, body: Any = None, paginate: bool = False) -> Any:
        argv = ["gh", "api", "--method", method, "--header", API_VERSION, f"repos/{self.repository}/{endpoint}"]
        if paginate:
            argv += ["--paginate", "--slurp"]
        if body is not None:
            argv += ["--input", "-"]
        route = endpoint.split("?", 1)[0]
        result = process.run(argv, env=self.env, timeout=120, capture=True, check=False,
                             text=None if body is None else json.dumps(body))
        if result.returncode:
            status = STATUS.search(result.stderr or "")
            reason = f"HTTP {status[1]}" if status else f"gh exit code {result.returncode}"
            raise IvmBenchError(f"GitHub API {method} {route} failed: {reason}")
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError:
            raise IvmBenchError(f"GitHub API {method} {route} returned invalid JSON") from None

    def call(self, method: str, endpoint: str, body: Any = None) -> Any:
        return self._gh(method, endpoint, body)

    def get(self, endpoint: str) -> Any:
        return self._gh("GET", endpoint)

    def get_all(self, endpoint: str, key: str | None = None) -> list[Any]:
        """Every item of a paginated list; `key` names the list inside each page object, if the pages are objects."""
        pages = self._gh("GET", endpoint, paginate=True)
        if key is not None and isinstance(pages, list) and all(isinstance(page, dict) for page in pages):
            pages = [page.get(key) for page in pages]
        require(isinstance(pages, list) and all(isinstance(page, list) for page in pages),
                "Expected a paginated GitHub list")
        return [item for page in pages for item in page]

    def branch_head(self, branch: str) -> str:
        sha = self.get(f"git/ref/heads/{branch}")["object"]["sha"]
        require(is_sha(sha), f"Cannot resolve {self.repository}@{branch}")
        return sha

    def require_commit(self, sha: str) -> None:
        require(self.get(f"git/commits/{sha}").get("sha") == sha, f"{self.repository} has no commit {sha}")

    def require_pin(self, pin: Pin) -> None:
        GitHubApi(self.env, pin.repository).require_commit(pin.commit)
