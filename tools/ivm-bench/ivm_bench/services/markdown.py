"""Render the production report and local preview from the same compact native-diff template."""

from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlencode

from ivm_bench.adapters.storage import BASE_URL, SITE_ORIGIN
from ivm_bench.domain.comparison import SOURCE_REPO, Comparison
from ivm_bench.domain.errors import require
from ivm_bench.domain.timing import percent_text, seconds_text

MARKER = "<!-- openivm-sf100-report -->"
COMMENT_LIMIT = 65536
GITHUB = "https://github.com"


@dataclass(frozen=True)
class ReportLinks:
    """Public artifacts in CI, or files beside comment.md in a local preview."""

    parquet: str
    image: str
    view: str | None
    attempt: str | None

    @classmethod
    def public(cls, comparison: Comparison) -> "ReportLinks":
        parquet = f"{BASE_URL}/{comparison.parquet_name}"
        selection = urlencode({"a": f"execution:{comparison.execution_id('main')}",
                               "b": f"execution:{comparison.execution_id('pr')}", "sf": comparison.scale_factor,
                               "layout": "compact"})
        view = f"{SITE_ORIGIN}/benchmark/?data={quote(parquet, safe='')}#openivm/diff?{selection}"
        return cls(parquet, f"{BASE_URL}/{comparison.image_name('diff')}", view,
                   f"{GITHUB}/{SOURCE_REPO}/actions/runs/{comparison.run_id}/attempts/{comparison.attempt}")

    @classmethod
    def local(cls, comparison: Comparison) -> "ReportLinks":
        return cls(f"../measurement/{comparison.parquet_name}", "../exports/diff.png", None, None)


class CommentRenderer:
    def __init__(self, links: ReportLinks) -> None:
        self.links = links

    def render(self, r: dict[str, Any]) -> str:
        links = self.links
        main, pr = r["main"]["sha"], r["pr"]["sha"]
        sf, e2e = r["scale_factor"], r["e2e"]
        batches = "+".join(f"B{b['batch']}" for b in r["batches"])
        parity = ("not checked (validation disabled)" if r["validation_status"] == "not_run"
                  else f"passed ({r['validation_mode']} validation)")
        artifacts = [f"[Live diff view]({links.view})"] if links.view else []
        artifacts.append(f"[Parquet]({links.parquet})")
        if links.attempt:
            artifacts.append(f"[Workflow run]({links.attempt})")
        source = f"{GITHUB}/{SOURCE_REPO}"
        text = "\n".join([
            MARKER,
            f"<!-- run:{r['run_id']} attempt:{r['run_attempt']} head:{pr} -->",
            f"<!-- report-format:native-diff/1 main:{main} benchmark:{r['bench_sha']} "
            f"renderer:{r['site_sha']} tooling:{r['tooling_sha']} parquet-sha256:{r['parquet_sha256']} -->",
            f"## SF{sf} Spark OpenIVM · main vs PR · {batches}", "",
            f"E2E ({batches}): main {seconds_text(e2e['main_s'])} s → PR {seconds_text(e2e['pr_s'])} s · "
            f"Δ {seconds_text(e2e['delta_s'], '+')} s ({percent_text(e2e)}) · "
            "one pass per revision, same runner.", "",
            f"![SF{sf} native diff: main vs PR, {batches}]({links.image})", "",
            " · ".join(artifacts), "",
            f"Measured [main `{main[:12]}`]({source}/commit/{main}) → [PR `{pr[:12]}`]({source}/commit/{pr}). "
            f"Parity: {parity}. Green means report delivered, not no regression.",
        ])
        require(len(text.encode("utf-8")) <= COMMENT_LIMIT, "Complete report exceeds GitHub's comment budget")
        return text
