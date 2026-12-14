"""GitHub REST calls for one repository; errors carry the status, never a response body."""

import json
import re
import urllib.error
import urllib.request
from typing import Any

from ivm_bench.domain.comparison import Pin, SOURCE_REPO, is_sha
from ivm_bench.domain.errors import IvmBenchError, require

API = "https://api.github.com"
NEXT = re.compile(r'<(https://api\.github\.com/[^>]+)>;\s*rel="next"')


class GitHubApi:
    def __init__(self, token: str | None, repository: str = SOURCE_REPO) -> None:
        self._token = token
        self.repository = repository

    def _send(self, method: str, url: str, body: Any = None) -> tuple[Any, str]:
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
                   "User-Agent": "openivm-spark-ivm-bench"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        data = None if body is None else json.dumps(body).encode()
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.loads(response.read(32 << 20)), response.headers.get("Link", "")
        except urllib.error.HTTPError as error:
            path = url.removeprefix(API).split("?", 1)[0]
            raise IvmBenchError(f"GitHub API {method} {path} failed: HTTP {error.code}") from None
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
            raise IvmBenchError(f"GitHub API {method} failed: {type(error).__name__}") from None

    def call(self, method: str, endpoint: str, body: Any = None) -> Any:
        return self._send(method, f"{API}/repos/{self.repository}/{endpoint}", body)[0]

    def get(self, endpoint: str) -> Any:
        return self.call("GET", endpoint)

    def get_all(self, endpoint: str) -> list[Any]:
        items: list[Any] = []
        url: str | None = f"{API}/repos/{self.repository}/{endpoint}"
        while url:
            page, link = self._send("GET", url)
            require(isinstance(page, list), "Expected a paginated GitHub list")
            items.extend(page)
            match = NEXT.search(link)
            url = match[1] if match else None
        return items

    def branch_head(self, branch: str) -> str:
        sha = self.get(f"git/ref/heads/{branch}")["object"]["sha"]
        require(is_sha(sha), f"Cannot resolve {self.repository}@{branch}")
        return sha

    def require_commit(self, sha: str) -> None:
        require(self.get(f"git/commits/{sha}").get("sha") == sha, f"{self.repository} has no commit {sha}")

    def require_pin(self, pin: Pin) -> None:
        GitHubApi(self._token, pin.repository).require_commit(pin.commit)
