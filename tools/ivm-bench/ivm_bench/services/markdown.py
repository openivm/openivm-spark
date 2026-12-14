"""Render report.json as the compact pull request comment (or its local, on-disk equivalent)."""

import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from ivm_bench.adapters.storage import BASE_URL, SITE_ORIGIN
from ivm_bench.domain.comparison import ROLES, SOURCE_REPO, Comparison
from ivm_bench.domain.errors import require
from ivm_bench.domain.timing import LABELS, percent_text, seconds_text

MARKER = "<!-- openivm-sf100-report -->"
COMMENT_LIMIT = 65536
GITHUB = "https://github.com"
TITLES = {"main": "Main", "pr": "PR"}


@dataclass(frozen=True)
class ReportLinks:
    """Where the comment points: public blobs and live views in CI, files beside comment.md locally."""

    parquet: str
    images: dict[str, str]
    views: dict[str, str] | None
    attempt: str | None

    @classmethod
    def public(cls, comparison: Comparison) -> "ReportLinks":
        parquet = f"{BASE_URL}/{comparison.parquet_name}"
        view = (f"{SITE_ORIGIN}/benchmark/?data={quote(parquet, safe='')}"
                f"#openivm/overview?sf={comparison.scale_factor}&role=")
        return cls(parquet, {role: f"{BASE_URL}/{comparison.image_name(role)}" for role in ROLES},
                   {role: view + role for role in ROLES},
                   f"{GITHUB}/{SOURCE_REPO}/actions/runs/{comparison.run_id}/attempts/{comparison.attempt}")

    @classmethod
    def local(cls, comparison: Comparison) -> "ReportLinks":
        return cls(f"../measurement/{comparison.parquet_name}",
                   {role: f"../exports/{role}.png" for role in ROLES}, None, None)


def inline(value: str) -> str:
    # Dynamic labels come from the checked inventory; encode other punctuation in case labels evolve.
    require(value and value.isprintable(), "Invalid display text")
    return "<code>" + "".join(
        c if c.isascii() and (c.isalnum() or c in " ._-")
        else "&#64;&#8203;" if c == "@" else f"&#{ord(c)};" for c in value
    ) + "</code>"


def table_row(label: str, row: dict[str, Any]) -> str:
    return (f"| {label} | {seconds_text(row['main_s'])} | {seconds_text(row['pr_s'])} | "
            f"{seconds_text(row['delta_s'], '+')} | {percent_text(row)} | "
            f"{LABELS.get(row.get('verdict'), '—')} |")


class CommentRenderer:
    TABLE = ["| | Main (s) | PR (s) | Δ (s) | Δ % | Advisory |", "|---|---:|---:|---:|---:|---|"]

    def __init__(self, links: ReportLinks) -> None:
        self.links = links

    def render(self, r: dict[str, Any]) -> str:
        links = self.links
        main, pr = r["main"]["sha"], r["pr"]["sha"]
        bench, site = r["bench_sha"], r["site_sha"]
        sf = r["scale_factor"]
        source, harness, renderer = (f"{GITHUB}/{repo}" for repo in
                                     (SOURCE_REPO, "openivm/ivm-bench", "openivm/openivm-site"))
        e2e, merge = r["e2e"], r["delta_merge"]
        measured = [f"B{b['batch']}" for b in r["batches"]]
        mix = "/".join(f"{b['insert_pct']}%" for b in r["batches"])
        parity = ("not checked (validation disabled)" if r["validation_status"] == "not_run"
                  else f"passed ({r['validation_mode']} validation)")
        # Show the inventory's shared package prefix once instead of on every query row.
        scope = os.path.commonprefix([q["model_id"] for q in r["queries"]]).rpartition(".")[0]

        def name(q: dict[str, Any]) -> str:
            return inline(q["model_id"][len(scope) + 1:] if scope else q["model_id"])

        artifacts = [f"[{TITLES[role]} live view]({links.views[role]})" for role in ROLES] if links.views else []
        artifacts += [f"[{TITLES[role]} PNG]({links.images[role]})" for role in ROLES]
        artifacts.append(f"[Paired Parquet]({links.parquet})")
        lines = [
            MARKER,
            f"<!-- run:{r['run_id']} attempt:{r['run_attempt']} head:{pr} -->",
            f"## SF{sf} Spark OpenIVM · PR [`{pr[:12]}`]({source}/commit/{pr}) · "
            f"E2E {seconds_text(e2e['delta_s'], '+')} s ({percent_text(e2e)}) · {LABELS[e2e['verdict']]}", "",
            "**Green check = benchmark and report delivered, not “no regression”.** "
            "One pass per revision (main, then PR, same runner): markers are advisory, not statistical. "
            f"Parity: {parity}.", "",
            *self.TABLE, table_row(f"**E2E** ({'+'.join(measured)})", e2e),
            *(table_row(f"B{b['batch']}", b) for b in r["batches"]),
            table_row(f"Mean query (n={r['matched_queries']})", r["mean_query"]), "",
            f"**{r['matched_queries']}/{r['expected_queries']}** queries matched · "
            + " · ".join(f"{LABELS[k]} **{v}**" for k, v in r["verdict_counts"].items()), "",
            " · ".join(artifacts), "",
            "### Largest query changes", "", *self.TABLE,
            *(table_row(f"B{q['batch']} {name(q)}", q) for q in r["top_changes"]),
        ]
        for batch in sorted({q["batch"] for q in r["queries"]}):
            items = [q for q in r["queries"] if q["batch"] == batch]
            lines.extend(["", f"<details><summary>B{batch}: all {len(items)} queries</summary>", "",
                          *self.TABLE, *(table_row(name(q), q) for q in items), "", "</details>"])
        job = f" · [Job]({r['job_url']})" if r["job_url"] else ""
        attempt = f" · [Workflow attempt]({links.attempt})" if links.attempt else ""
        lines.extend([
            "", "<details><summary>Method and provenance</summary>", "",
            f"- **Workload:** TPC-DI standard SF{sf}; {'/'.join(measured)} inserts {mix} · "
            f"[Configuration]({harness}/blob/{bench}/src/.scripts/paired-benchmark.sh) · "
            f"[Model inventory]({harness}/blob/{bench}/tools/spark-openivm-model-inventory.json)",
            "- **Method:** one measured pass of main, then PR, on the same runner after a separate vanilla "
            "Spark warm-up that does not warm their JVMs. Both passes use fresh state and the same prepared inputs.",
            f"- **Delta MERGE (both passes):** materializeSource {inline(merge['materialize_source'])} · "
            f"failSourceCachedAfterMaterialization <code>{str(merge['fail_source_cached']).lower()}</code>",
            "- **E2E** sums engine batch wall times, excluding setup, warm-up, rendering and publication. "
            "**Mean query** is over the same model/batch executions, not over percentages.",
            "- **Advisory:** a change must exceed both 15% of main and 1 s per query (5 s for E2E), in either "
            "direction. Equality is within margin; a zero baseline has no percentage verdict. Seconds are "
            "rounded to milliseconds" + (f"; query names omit {inline(scope + '.')}" if scope else "") + ".",
            f"- **Revisions:** [Main `{main[:12]}`]({source}/commit/{main}) · [PR `{pr[:12]}`]({source}/commit/{pr}) · "
            f"[Harness `{bench[:12]}`]({harness}/commit/{bench}) · [Renderer `{site[:12]}`]({renderer}/commit/{site}) · "
            f"[Tooling `{r['tooling_sha'][:12]}`]({source}/commit/{r['tooling_sha']}){attempt}",
            f"- **Runner:** {inline(r['runner'])}{job}",
        ])
        for role in ROLES:
            native = []
            for key, label in (("openivm", "OpenIVM"), ("lpts", "LPTS")):
                sha = r[role]["source_pins"][key]
                repo = r[role]["source_repos"].get(key)
                value = f"{label} `{sha[:12]}`"
                native.append(f"[{value}]({GITHUB}/{repo}/commit/{sha})" if repo else value)
            lines.append(f"- **{TITLES[role]} native sources:** " + " · ".join(native))
        headers = ([f"[{TITLES[role]} live view]({links.views[role]})" for role in ROLES] if links.views
                   else [TITLES[role] for role in ROLES])
        lines.extend(["", "</details>", "", "### Renderer exports", "",
                      " | ".join(["", *headers, ""]).strip(), "|---|---|",
                      " | ".join(["", *(f'<img src="{links.images[role]}" width="410" '
                                        f'alt="{TITLES[role]} SF{sf} overview">' for role in ROLES), ""]).strip()])
        text = "\n".join(lines)
        require(len(text.encode("utf-8")) <= COMMENT_LIMIT, "Complete report exceeds GitHub's comment budget")
        return text
