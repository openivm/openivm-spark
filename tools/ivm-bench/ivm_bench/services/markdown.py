"""Render the production report and local preview from the same compact native-diff template."""

import hashlib
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

from ivm_bench.adapters.storage import BASE_URL, SITE_ORIGIN
from ivm_bench.domain.comparison import SOURCE_REPO, Comparison, is_digest
from ivm_bench.domain.documents import canonical_json
from ivm_bench.domain.errors import require
from ivm_bench.domain.timing import percent_text, seconds_text
from ivm_bench.services.history import MIN_SAMPLES

MARKER = "<!-- openivm-sf100-report -->"
COMMENT_LIMIT = 65536
GITHUB = "https://github.com"


def diff_url(origin: str, parquet: str, comparison: Comparison, history_sha256: str | None = None) -> str:
    query = {"data": parquet}
    if history_sha256 is not None:
        require(is_digest(history_sha256), "Invalid history digest for diff view")
        query["history"] = history_sha256
    selection = urlencode({"a": f"execution:{comparison.execution_id('main')}",
                           "b": f"execution:{comparison.execution_id('pr')}", "sf": comparison.scale_factor,
                           "layout": "compact"})
    return f"{origin}/benchmark/?{urlencode(query)}#openivm/diff?{selection}"


def history_lines(batches: list[dict[str, Any]], history: dict[str, Any]) -> list[str]:
    count = len(history["samples"])
    caption = (f"Insufficient history: {count} comparable earlier main runs; {MIN_SAMPLES} needed."
               if count < MIN_SAMPLES else f"Earlier main: n={count} · mean ± 2 sample SD · advisory")
    lines = [caption, ""]
    warnings = []
    for batch in batches:
        label = f"B{batch['batch']}"
        main, pr = batch["main_s"], batch["pr_s"]
        limits = history["bounds"][label.lower()]
        display = seconds_text
        if limits is not None:
            low, high = limits["lower_s"], limits["upper_s"]
            if any((v < low and seconds_text(v) == seconds_text(low))
                   or (v > high and seconds_text(v) == seconds_text(high)) for v in (main, pr)):
                display = str
        text = f"- **{label}**: main {display(main)} s → PR {display(pr)} s"
        if limits is not None:
            text += f" · mean {display(limits['mean_s'])} s · range {display(low)}–{display(high)} s"
            if main > high and pr > high:
                text += " · **both main and PR above range**"
            else:
                standing = ["above" if value > high else "below" if value < low else "within" for value in (main, pr)]
                text += f" · main {standing[0]}, PR {standing[1]}"
                if pr > high:
                    warnings.append(f"> **{label}: PR exceeds the historical upper limit; this run's main does not.**")
        lines.append(text)
    if warnings:
        lines.extend(["", "> [!WARNING]", *warnings])
    return [*lines, ""]


@dataclass(frozen=True)
class ReportLinks:
    """Public artifacts in CI, or files beside comment.md in a local preview."""

    parquet: str
    image: str
    view: str | None
    attempt: str | None
    history_sha256: str | None = None

    @classmethod
    def public(cls, comparison: Comparison, history_sha256: str | None = None) -> "ReportLinks":
        parquet = f"{BASE_URL}/{comparison.parquet_name}"
        view = diff_url(SITE_ORIGIN, parquet, comparison, history_sha256)
        return cls(parquet, f"{BASE_URL}/{comparison.image_name('diff')}", view,
                   f"{GITHUB}/{SOURCE_REPO}/actions/runs/{comparison.run_id}/attempts/{comparison.attempt}",
                   history_sha256)

    @classmethod
    def local(cls, comparison: Comparison) -> "ReportLinks":
        return cls(f"../measurement/{comparison.parquet_name}", "../exports/diff.png", None, None)


class CommentRenderer:
    def __init__(self, links: ReportLinks) -> None:
        self.links = links

    def render(self, r: dict[str, Any], history: dict[str, Any] | None = None) -> str:
        links = self.links
        digest = hashlib.sha256(canonical_json(history).encode()).hexdigest() if history is not None else None
        require(digest == links.history_sha256, "Comment and live view disagree on main history")
        history_stamp = f" history-sha256:{digest}" if digest else ""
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
            f"renderer:{r['site_sha']} tooling:{r['tooling_sha']} parquet-sha256:{r['parquet_sha256']}{history_stamp} -->",
            f"## SF{sf} Spark OpenIVM · main vs PR · {batches}", "",
            f"E2E ({batches}): main {seconds_text(e2e['main_s'])} s → PR {seconds_text(e2e['pr_s'])} s · "
            f"Δ {seconds_text(e2e['delta_s'], '+')} s ({percent_text(e2e)}) · "
            "one pass per revision, same runner.", "",
            *(history_lines(r["batches"], history) if history is not None else []),
            f"![SF{sf} native diff: main vs PR, {batches}]({links.image})", "",
            " · ".join(artifacts), "",
            f"Measured [main `{main[:12]}`]({source}/commit/{main}) → [PR `{pr[:12]}`]({source}/commit/{pr}). "
            f"Parity: {parity}. Green means report delivered, not no regression.",
        ])
        require(len(text.encode("utf-8")) <= COMMENT_LIMIT, "Complete report exceeds GitHub's comment budget")
        return text
