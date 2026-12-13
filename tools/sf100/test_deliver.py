import unittest
from unittest.mock import patch

import deliver


class BotDelivery(unittest.TestCase):
    def setUp(self):
        self.comments = [{"id": 7, "user": {"login": "human", "type": "User"}, "body": self.report(10, 1)}]
        self.sha = "a" * 40
        self.latest = 10
        self.attempt = 1
        self.writes = []
        self.api = patch.object(deliver, "api", side_effect=self.call).start()
        self.addCleanup(patch.stopall)

    @staticmethod
    def report(run, attempt):
        return f"{deliver.MARKER}\n<!-- run:{run} attempt:{attempt} head:{'a' * 40} -->\n❌ slower"

    def call(self, endpoint, method="GET", data=None, paginate=False):
        if endpoint == "pulls/5":
            return {"state": "open", "base": {"ref": "main"}, "head": {"repo": {"full_name": deliver.REPO},
                                                                       "sha": self.sha, "ref": "test"}}
        if endpoint.startswith("actions/runs/"):
            return {"event": "pull_request", "head_sha": self.sha, "run_attempt": self.attempt, "workflow_id": 55}
        if endpoint.startswith("actions/workflows/55/runs?"):
            return {"workflow_runs": [{"id": self.latest, "head_branch": "test"}]}
        if paginate:
            return [self.comments]
        if method == "POST":
            self.writes.append(method)
            self.comments.append({"id": 8, "user": {"login": "github-actions[bot]", "type": "Bot"},
                                  "body": data["body"], "html_url": "comment-8"})
            return self.comments[-1]
        if endpoint == "issues/comments/8":
            if method == "PATCH":
                self.writes.append(method)
                self.comments[-1]["body"] = data["body"]
            return self.comments[-1]
        self.fail(f"Unexpected API call: {method} {endpoint}")

    def send(self, attempt=1):
        return deliver.deliver(5, "a" * 40, 10, attempt, self.report(10, attempt))

    def test_slower_report_creates_then_updates_only_bot_comment(self):
        self.assertEqual(self.send(), "comment-8")
        self.attempt = 2
        self.assertEqual(self.send(2), "comment-8")
        self.assertEqual(self.writes, ["POST", "PATCH"])
        self.assertEqual(self.comments[0]["body"], self.report(10, 1))

    def test_rerun_delivery_links_original_measurement_and_current_attempt(self):
        self.attempt = 2
        deliver.deliver(5, self.sha, 10, 2, self.report(10, 1), measured_attempt=1)
        body = self.comments[-1]["body"]
        self.assertEqual(deliver.stamp(body), (10, 2, self.sha))
        self.assertIn("actions/runs/10/attempts/2", body)

    def test_superseded_head_run_and_attempt_never_write(self):
        self.sha = "b" * 40
        with self.assertRaisesRegex(ValueError, "superseded"):
            self.send()
        self.sha = "a" * 40
        self.latest = 11
        with self.assertRaisesRegex(ValueError, "newer workflow"):
            self.send()
        self.latest = 10
        self.attempt = 2
        with self.assertRaisesRegex(ValueError, "current attempt"):
            self.send()
        self.assertEqual(self.writes, [])

    def test_newer_posted_report_is_not_replaced(self):
        self.comments.append({"id": 8, "user": {"login": "github-actions[bot]", "type": "Bot"},
                              "body": self.report(11, 1)})
        with self.assertRaisesRegex(ValueError, "already been delivered"):
            self.send()
        self.assertEqual(self.writes, [])
