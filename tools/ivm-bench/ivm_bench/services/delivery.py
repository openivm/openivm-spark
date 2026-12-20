"""Append immutable report comments, deduplicating retries without letting a stale attempt win."""

import re

from ivm_bench.adapters.github import GitHubApi
from ivm_bench.context import ActionsContext
from ivm_bench.domain.comparison import SOURCE_REPO
from ivm_bench.domain.errors import IvmBenchError, require, require_eligible
from ivm_bench.services.markdown import COMMENT_LIMIT, MARKER

BOT = "github-actions[bot]"
# The workflow's run-name prefix for PR events that measure; every other run supersedes nothing.
MEASURING = "ivm-bench: measuring "
STAMP = re.compile(r"<!-- run:([1-9][0-9]*) attempt:([1-9][0-9]*) head:([a-f0-9]{40}) -->")


def stamp(body: str) -> tuple[int, int, str]:
    lines = body.splitlines()
    match = STAMP.fullmatch(lines[1]) if len(lines) >= 2 and lines[0] == MARKER else None
    require(match, "Missing or invalid report comment identity")
    assert match is not None
    return int(match[1]), int(match[2]), match[3]


class CommentDelivery:
    """The report comment of one pull request head, delivered by one workflow attempt."""

    def __init__(self, api: GitHubApi, pr: int, head: str, run: int, attempt: int) -> None:
        self.api = api
        self.pr, self.head, self.run, self.attempt = pr, head, run, attempt

    @classmethod
    def of(cls, api: GitHubApi, actions: ActionsContext) -> "CommentDelivery":
        return cls(api, actions.pull_request["number"], actions.expected_head, int(actions.run_id), actions.attempt)

    def require_current(self) -> None:
        """This attempt still measures the open, ready PR's head, and no newer run for that head exists."""
        info = self.api.get(f"pulls/{self.pr}")
        require_eligible((info["state"], info["draft"], info["base"]["ref"], info["head"]["repo"]["full_name"],
                          info["head"]["sha"]) == ("open", False, "main", SOURCE_REPO, self.head),
                         "The PR is closed or a draft, no longer targets main, or its head was superseded")
        identity = self.api.get(f"actions/runs/{self.run}")
        require_eligible((identity["event"], identity["head_sha"], identity["run_attempt"])
                         == ("pull_request", self.head, self.attempt),
                         "Workflow execution is not the current attempt for this PR head")
        runs = self.api.get_all(f"actions/workflows/{identity['workflow_id']}/runs"
                                f"?event=pull_request&head_sha={self.head}&per_page=100", "workflow_runs")
        require_eligible(not any(item["id"] > self.run and item["head_branch"] == info["head"]["ref"]
                                 and item["display_title"].startswith(MEASURING) for item in runs),
                         "A newer workflow run exists for this PR head")

    def deliver(self, body: str, measured_attempt: int) -> tuple[str, str]:
        require(1 <= measured_attempt <= self.attempt and stamp(body) == (self.run, measured_attempt, self.head),
                "Report comment belongs to another measurement")
        if measured_attempt != self.attempt:
            marker, _, detail = body.split("\n", 2)
            body = (f"{marker}\n<!-- run:{self.run} attempt:{self.attempt} head:{self.head} -->\n{detail}\n\n"
                    f"Delivery retried without resampling: [attempt {self.attempt}]"
                    f"(https://github.com/{SOURCE_REPO}/actions/runs/{self.run}/attempts/{self.attempt}).\n")
        require(len(body.encode()) <= COMMENT_LIMIT, "Report comment exceeds GitHub's limit")
        self.require_current()
        comments = [c for c in self.api.get_all(f"issues/{self.pr}/comments?per_page=100")
                    if c["user"]["login"] == BOT and c["user"]["type"] == "Bot"
                    and c["body"].splitlines()[:1] == [MARKER]]
        identities = [(comment, stamp(comment["body"])) for comment in comments]
        if any(identity[:2] > (self.run, self.attempt) for _, identity in identities):
            raise IvmBenchError("A newer report has already been delivered")
        matching = [comment for comment, identity in identities
                    if identity == (self.run, self.attempt, self.head)]
        require(len(matching) <= 1, "Multiple bot-owned report comments have the same delivery identity")
        if matching:
            require(matching[0]["body"] == body,
                    "Report body differs from the already delivered run, attempt, and head; refusing to edit history")
        self.require_current()
        result = matching[0] if matching else self.api.call("POST", f"issues/{self.pr}/comments", {"body": body})
        saved = self.api.get(f"issues/comments/{result['id']}")
        require(saved["body"] == body and saved["user"]["login"] == BOT and saved["user"]["type"] == "Bot",
                "Posted report did not match readback")
        self.require_current()
        return saved["html_url"], saved["body"]
