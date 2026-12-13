"""Deliver one report to the current PR head, under a per-PR Actions concurrency lock."""

import argparse
import json
import re
import subprocess
from pathlib import Path


REPO = "openivm/openivm-spark"
MARKER = "<!-- openivm-sf100-report -->"
STAMP = re.compile(r"<!-- run:([1-9][0-9]*) attempt:([1-9][0-9]*) head:([a-f0-9]{40}) -->")


def api(endpoint, *, method="GET", data=None, paginate=False):
    cmd = ["gh", "api", "--method", method, f"repos/{REPO}/{endpoint}"]
    if paginate:
        cmd += ["--paginate", "--slurp"]
    if data is not None:
        cmd += ["--input", "-"]
    response = subprocess.run(cmd, check=True, text=True,
                              stdout=subprocess.PIPE, input=None if data is None else json.dumps(data))
    return json.loads(response.stdout)


def current(pr, head, run, attempt):
    info = api(f"pulls/{pr}")
    if (info["state"], info["base"]["ref"], info["head"]["repo"]["full_name"], info["head"]["sha"]) != (
            "open", "main", REPO, head):
        raise ValueError("The PR is closed, no longer targets main, or its head was superseded")
    identity = api(f"actions/runs/{run}")
    if identity["event"] != "pull_request" or identity["head_sha"] != head or identity["run_attempt"] != attempt:
        raise ValueError("Workflow execution is not the current attempt for this PR head")
    runs = api(f"actions/workflows/{identity['workflow_id']}/runs?event=pull_request&head_sha={head}&per_page=100")
    if any(item["id"] > run and item["head_branch"] == info["head"]["ref"] for item in runs["workflow_runs"]):
        raise ValueError("A newer workflow run exists for this PR head")


def stamp(body):
    lines = body.splitlines()
    match = STAMP.fullmatch(lines[1]) if len(lines) >= 2 and lines[0] == MARKER else None
    if not match:
        raise ValueError("Missing or invalid SF100 comment identity")
    return int(match[1]), int(match[2]), match[3]


def deliver(pr, head, run, attempt, body, measured_attempt=None):
    measured = attempt if measured_attempt is None else measured_attempt
    if not 1 <= measured <= attempt or stamp(body) != (run, measured, head):
        raise ValueError("Report comment belongs to another measurement")
    if measured != attempt:
        marker, _, detail = body.split("\n", 2)
        body = (f"{marker}\n<!-- run:{run} attempt:{attempt} head:{head} -->\n{detail}\n\n"
                f"Delivery retried without resampling: [attempt {attempt}]"
                f"(https://github.com/{REPO}/actions/runs/{run}/attempts/{attempt}).\n")
    if len(body.encode()) > 65536:
        raise ValueError("Report comment exceeds GitHub's limit")
    current(pr, head, run, attempt)
    pages = api(f"issues/{pr}/comments?per_page=100", paginate=True)
    comments = [c for page in pages for c in page if c["user"]["login"] == "github-actions[bot]"
                and c["user"]["type"] == "Bot" and c["body"].splitlines()[:1] == [MARKER]]
    if len(comments) > 1:
        raise ValueError("Multiple bot-owned report comments; refusing to overwrite an ambiguous report")
    if comments and stamp(comments[0]["body"])[:2] > (run, attempt):
        raise ValueError("A newer report has already been delivered")
    current(pr, head, run, attempt)
    if comments:
        result = api(f"issues/comments/{comments[0]['id']}", method="PATCH", data={"body": body})
    else:
        result = api(f"issues/{pr}/comments", method="POST", data={"body": body})
    saved = api(f"issues/comments/{result['id']}")
    if saved["body"] != body or saved["user"]["login"] != "github-actions[bot]":
        raise ValueError("Posted report did not match readback")
    current(pr, head, run, attempt)
    return saved["html_url"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pr", required=True, type=int)
    parser.add_argument("--head", required=True)
    parser.add_argument("--run", required=True, type=int)
    parser.add_argument("--attempt", required=True, type=int)
    parser.add_argument("--measured-attempt", type=int)
    parser.add_argument("--comment", type=Path, help="Omit to only perform the current-head/attempt preflight")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-f0-9]{40}", args.head) or min(args.pr, args.run, args.attempt) < 1:
        parser.error("Invalid GitHub execution identity")
    if args.comment is None:
        current(args.pr, args.head, args.run, args.attempt)
    else:
        print(deliver(args.pr, args.head, args.run, args.attempt, args.comment.read_text(encoding="utf-8"),
                      args.measured_attempt))
