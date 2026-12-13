"""Validate a paired SF100 snapshot and render its advisory PR report."""
import argparse
import hashlib
import json
import math
import os
import re
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote

import duckdb


ROLES = ("main", "pr")
BATCHES = (1, 2, 3)
ENGINE = "spark-openivm"
WORKLOAD = "tpc-di/standard/sf100"
MIX = {"1": 100, "2": 1, "3": 2}
SECTIONS = {"run", "engine_batch", "model", "operator", "lineage", "resource", "log"}
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
SOURCE = "https://github.com/openivm/openivm-spark"
BENCH = "https://github.com/openivm/ivm-bench"
SITE = "https://github.com/openivm/openivm-site"
BLOBS = "https://ivmbench.blob.core.windows.net/parquet-openivm-spark"
COMMENT_LIMIT = 65536
LABELS = {
    "slower": "❌ slower",
    "faster": "✅ faster",
    "within_margin": "✅ within margin",
    "no_baseline": "⚪ zero baseline",
}
RUN_FIELDS = """
    comparison_id, comparison_role, execution_order, execution_id, commit_sha,
    source_repo, benchmark_repo, benchmark_commit_sha, renderer_commit_sha,
    run_id, run_attempt, run_url, runner, job_url, mode, workload, scale_factor,
    started_at, finished_at, batch_insert_pct_json, input_id, config_id,
    input_manifest_json, engine_config_json, protocol_json, engine_versions_json,
    source_pins_json, source_pin_repos_json, artifact_hashes_json, validation_mode, validation_status
"""


def check(condition, message):
    if not condition:
        raise ValueError(message)


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def number(value):
    return type(value) in (float, int, Decimal) and math.isfinite(value)


def seconds(value):
    check(number(value) and value >= 0, "Invalid timing: expected finite nonnegative seconds")
    return value


def decode(text):
    def unique(pairs):
        obj = {}
        for k, v in pairs:
            check(k not in obj, "Duplicate JSON key")
            obj[k] = v
        return obj

    def invalid(_):
        raise ValueError("Non-finite JSON number")

    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid)


def obj(text):
    result = decode(text)
    check(isinstance(result, dict), "Expected a JSON object")
    return result


def read_object(path):
    return obj(path.read_text(encoding="utf-8"))


def exact_mix(value):
    return (isinstance(value, dict) and value == MIX
            and all(number(x) for x in value.values()))


def inventory(path):
    spec = read_object(path)
    check((spec["schema"], spec["engine"], spec["workload"], spec["models_per_batch"])
          == ("ivmbench.model-inventory/1", ENGINE, "tpc-di/standard", 49),
          "Wrong pinned model inventory")
    items = {}
    names = set()
    for model in spec["models"]:
        mid, name, layer = (model[k] for k in ("model_id", "model_name", "layer"))
        check(isinstance(name, str) and re.fullmatch(r"[a-z][a-z0-9_]*", name)
              and mid == f"model.tpcdi.{name}" and mid not in items and name not in names,
              "Invalid or duplicate inventory model")
        items[mid] = (name, layer)
        names.add(name)
    check(len(items) == 49 and Counter(layer for _, layer in items.values())
          == {"bronze": 17, "silver": 14, "gold": 18}, "Incomplete pinned model inventory")
    return items


def fingerprint(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as file:
        while chunk := file.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def file_identity(path):
    st = path.stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def difference(main, pr, floor=None):
    main, pr = seconds(main), seconds(pr)
    # Use the decimal representations for the boundary decision: e.g. 7.59
    # minus 6.60 should not slip across a guardrail due to subtraction noise.
    base = Decimal(str(main))
    delta = Decimal(str(pr)) - base
    pct = float(100 * delta / base) if base else None
    check(pct is None or math.isfinite(pct), "Percentage overflow")
    out = {"main_s": float(main), "pr_s": float(pr), "delta_s": float(delta), "delta_pct": pct}
    if floor is not None:
        margin = max(Decimal(floor), Decimal("0.15") * base)
        out["margin_s"] = float(margin)
        out["verdict"] = ("no_baseline" if not base else
                          "slower" if delta > margin else
                          "faster" if -delta > margin else "within_margin")
    return out


def evidence_id(text):
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def run_evidence(row, role, args):
    sha = args.main if role == "main" else args.head
    cid = f"{args.run}.{args.attempt}"
    check((row["comparison_id"], row["execution_id"], row["execution_order"], row["commit_sha"])
          == (cid, f"{cid}.{role}", ROLES.index(role) + 1, sha),
          "Wrong measured execution identity or order")
    check((row["source_repo"], row["benchmark_repo"], row["benchmark_commit_sha"],
           row["renderer_commit_sha"]) == (
               "openivm/openivm-spark", "openivm/ivm-bench", args.bench, args.site),
          "Source, benchmark or renderer provenance mismatch")
    url = f"{SOURCE}/actions/runs/{args.run}"
    check(row["run_id"] == args.run and row["run_attempt"] == int(args.attempt)
          and row["run_url"] in (url, f"{url}/attempts/{args.attempt}"),
          "Workflow attempt mismatch")
    check((row["mode"], row["workload"], row["scale_factor"]) == ("paired", WORKLOAD, 100)
          and exact_mix(obj(row["batch_insert_pct_json"])), "Wrong workload or batch mix")
    check(isinstance(row["started_at"], datetime) and isinstance(row["finished_at"], datetime)
          and row["started_at"] <= row["finished_at"], "Invalid measured execution window")

    inputs = obj(row["input_manifest_json"])
    pins = obj(row["source_pins_json"])
    hashes = obj(row["artifact_hashes_json"])
    config = obj(row["engine_config_json"])
    check(row["input_id"] == evidence_id(row["input_manifest_json"]), "Prepared input digest mismatch")
    check(row["config_id"] == evidence_id(row["engine_config_json"]), "Engine configuration digest mismatch")
    repos = obj(row["source_pin_repos_json"])
    check(repos.keys() <= pins.keys() and all(isinstance(v, str) and
          re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}/[A-Za-z0-9][A-Za-z0-9._-]{0,99}", v)
          for v in repos.values()), "Invalid source pin repositories")
    protocol = obj(row["protocol_json"])
    versions = obj(row["engine_versions_json"])
    mode, status = row["validation_mode"], row["validation_status"]

    check(all(matches(DIGEST, row[k]) for k in ("input_id", "config_id"))
          and (inputs["workload"], inputs["scale_factor"], inputs["generator"])
          == ("standard", 100, "digen")
          and matches(SHA, inputs["generator_revision"])
          and exact_mix(inputs["batch_insert_pct"])
          and type(inputs["delta_table_count"]) is int and inputs["delta_table_count"] > 0
          and matches(DIGEST, inputs["manifest_sha256"]), "Invalid prepared input evidence")
    check({"openivm_spark", "openivm", "lpts", "duckdb", "tpcdi_generator"} <= pins.keys()
          and all(matches(SHA, pin) for pin in pins.values()) and pins["openivm_spark"] == sha
          and pins["tpcdi_generator"] == inputs["generator_revision"], "Invalid source pins")
    check({"spark_openivm_jar", "native_bundle", "runtime_image"} <= hashes.keys()
          and all(matches(DIGEST, h) for h in hashes.values()), "Invalid artifact hashes")
    check((versions["spark"], versions["scala"], versions["delta"])
          == ("4.1.0", "2.13.17", "4.2.0")
          and matches(re.compile(r"21(?:[.+_-][A-Za-z0-9._+-]+)?"), versions["java"]),
          "Invalid Spark runtime versions")
    check(type(config["dbt_threads"]) is int and config["dbt_threads"] == 4
          and all(isinstance(v, (str, bool)) or number(v) for v in config.values()),
          "Invalid engine configuration")
    check(type(config.get("delta_merge_materialize_source")) is str
          and type(config.get("delta_merge_fail_source_cached")) is bool,
          "Missing effective Delta MERGE settings")
    check((mode, status) in {("disabled", "not_run"), ("digest", "passed"), ("exact", "passed")}
          and config["openivm_validate"] is (mode != "disabled"), "Invalid parity status")
    warm = protocol["warmup"]
    check(warm["performed"] is True and warm["measured"] is False and warm["engine"] == "spark"
          and type(protocol["measured_passes"]) is int and protocol["measured_passes"] == 1
          and protocol["order"] == list(ROLES) and protocol["same_machine"] is True
          and protocol["state"] == "fresh_per_execution", "Invalid measured protocol")
    seconds(warm["duration_s"])
    job = row["job_url"]
    check(job is None or re.fullmatch(re.escape(url) + r"/job/[1-9][0-9]*", job), "Invalid job URL")
    check(isinstance(row["runner"], str) and 0 < len(row["runner"]) <= 255, "Missing runner identity")

    shared = {
        "input_id": row["input_id"], "config_id": row["config_id"], "inputs": inputs,
        "config": config, "protocol": protocol, "versions": versions, "runner": row["runner"],
        "validation_mode": mode, "validation_status": status, "job_url": job,
    }
    return {"sha": sha, "execution_id": row["execution_id"],
            "source_pins": pins, "source_repos": repos, "artifact_hashes": hashes}, shared


def analyze(args, *, dataset="ci"):
    # The CLI never accepts a dataset override; producer fixtures use this
    # internal parameter so synthetic data cannot be published by the workflow.
    check(all(matches(SHA, x) for x in (args.main, args.head, args.bench, args.site)),
          "Expected four full lowercase Git SHAs")
    check(all(re.fullmatch(r"[1-9][0-9]{0,19}", x) for x in (args.run, args.attempt)),
          "Expected positive decimal run and attempt IDs")
    cid = f"{args.run}.{args.attempt}"
    expected = inventory(args.inventory)
    manifest = read_object(args.manifest)
    path = args.parquet.resolve(strict=True)
    check(path.is_file() and not any(c in str(path) for c in "*?[]"),
          "Expected one local Parquet file, not a pattern")
    original = file_identity(path)
    digest, size = fingerprint(path)
    check(manifest["schema"] == "ivmbench.paired-manifest/1" and manifest["comparison_id"] == cid
          and manifest["benchmark_commit_sha"] == args.bench
          and manifest["parquet"] == args.head + ".parquet"
          and manifest["parquet_sha256"] == "sha256:" + digest
          and type(manifest["parquet_bytes"]) is int and manifest["parquet_bytes"] == size,
          "Manifest does not describe the supplied snapshot")

    report = {"comparison_id": cid, "parquet_sha256": digest, "parquet_bytes": size,
              "run_id": args.run, "run_attempt": int(args.attempt),
              "bench_sha": args.bench, "site_sha": args.site}
    batches = {role: {} for role in ROLES}
    models = {role: set() for role in ROLES}
    common, windows = {}, {}
    with duckdb.connect(":memory:") as db:
        raw = db.execute("SELECT key, value FROM parquet_kv_metadata(?)", [str(path)]).fetchall()
        meta = {k.decode(): v.decode() for k, v in raw}
        check(len(meta) == len(raw) and meta.get("ivmbench.schema_version") == "1.1"
              and meta.get("ivmbench.kind") == "paired-comparison"
              and meta.get("ivmbench.comparison_id") == cid and meta.get("dataset") == dataset
              and meta.get("workload") == WORKLOAD, "Wrong Parquet comparison metadata or dataset")
        db.read_parquet(str(path), hive_partitioning=False).create_view("snapshot")
        counts = dict(db.execute("SELECT section, count(*) FROM snapshot GROUP BY section").fetchall())
        claimed = obj(meta["section_rows"])
        check(set(counts) <= SECTIONS and all(type(v) is int and v >= 0 for v in claimed.values())
              and counts == {k: v for k, v in claimed.items() if v}
              and counts.get("run") == 2 and counts.get("engine_batch") == 6
              and counts.get("model") == 2 * len(BATCHES) * len(expected),
              "Wrong section coverage")

        identities = db.execute("""
            SELECT DISTINCT section, comparison_role, execution_id, commit_sha, engine, batch
            FROM snapshot
        """).fetchall()
        for section, role, eid, sha, engine, batch in identities:
            check(role in ROLES and eid == f"{cid}.{role}"
                  and sha == (args.main if role == "main" else args.head),
                  "Row belongs to the wrong execution")
            if section in ("run", "log"):
                check(engine in (None, ENGINE) and (batch is None or section == "log" and batch in BATCHES),
                      "Invalid run or log scope")
            else:
                check(engine == ENGINE and (batch is None or batch in BATCHES), "Wrong engine/batch")
            if section in ("engine_batch", "model"):
                check(batch in BATCHES, "Missing measured batch")

        runs = db.execute(f"SELECT {RUN_FIELDS} FROM snapshot WHERE section='run'")
        names = [col[0] for col in runs.description]
        for values in runs.fetchall():
            row = dict(zip(names, values))
            role = row["comparison_role"]
            check(role not in common, "Duplicate measured role")
            report[role], common[role] = run_evidence(row, role, args)
            windows[role] = row["started_at"], row["finished_at"]
        check(set(common) == set(ROLES) and windows["main"][1] <= windows["pr"][0],
              "Missing role or overlapping measured runs")
        # JSON canonicalization avoids Python treating true as equal to 1.
        check(json.dumps(common["main"], sort_keys=True, allow_nan=False)
              == json.dumps(common["pr"], sort_keys=True, allow_nan=False),
              "Prepared inputs, configuration or protocol differ")
        shared = common["main"]
        report.update(runner=shared["runner"], job_url=shared["job_url"])
        for key in ("input_id", "config_id", "validation_mode", "validation_status"):
            check(manifest[key] == shared[key], f"Manifest {key} mismatch")
            report[key] = shared[key]
        config = shared["config"]
        report["delta_merge"] = {"materialize_source": config["delta_merge_materialize_source"],
                                 "fail_source_cached": config["delta_merge_fail_source_cached"]}

        for role, batch, status, duration, total, failed, skipped in db.execute("""
            SELECT comparison_role, batch, status, duration_s, models_total, models_failed,
                   models_skipped FROM snapshot WHERE section='engine_batch'
        """).fetchall():
            check(batch not in batches[role] and (status, total, failed, skipped)
                  == ("succeeded", len(expected), 0, 0), "Duplicate or unsuccessful engine batch")
            batches[role][batch] = seconds(duration)
        for role, batch, mid, name, layer, kind, status, duration in db.execute("""
            SELECT comparison_role, batch, model_id, model_name, layer, resource_type, status,
                   execution_time_s FROM snapshot WHERE section='model'
        """).fetchall():
            key = batch, mid
            check(key not in models[role] and mid in expected and name == expected[mid][0]
                  and (layer is None or layer == expected[mid][1])
                  and kind == "model" and status == "success", "Unexpected, duplicate or failed model")
            seconds(duration)
            models[role].add(key)

        db.execute("""
            CREATE TEMP TABLE matched AS
            SELECT a.batch, a.model_id, a.execution_time_s AS main_s, b.execution_time_s AS pr_s
            FROM snapshot a JOIN snapshot b USING (engine, batch, model_id)
            WHERE a.section = 'model' AND b.section = 'model' AND a.engine = ?
              AND a.execution_id = ? AND b.execution_id = ?
        """, [ENGINE, report["main"]["execution_id"], report["pr"]["execution_id"]])
        queries = [dict(batch=b, model_id=mid, **difference(main, pr, 1))
                   for b, mid, main, pr in db.execute("SELECT * FROM matched ORDER BY batch, model_id").fetchall()]
        mean = difference(*db.execute("SELECT avg(main_s), avg(pr_s) FROM matched").fetchone())
    check(original == file_identity(path), "Parquet changed during analysis")

    keys = {(b, mid) for b in BATCHES for mid in expected}
    legs = manifest["executions"]
    check(isinstance(legs, list) and len(legs) == 2, "Manifest needs two measured executions")
    totals = {}
    for role, leg in zip(ROLES, legs):
        check(set(batches[role]) == set(BATCHES) and set(models[role]) == keys,
              "Missing or unexpected exact model/batch identities")
        elapsed = [batches[role][b] for b in BATCHES]
        # Sum the three recorded decimals before applying a strict threshold.
        totals[role] = sum(Decimal(str(value)) for value in elapsed)
        check((leg["role"], leg["execution_id"], leg["commit_sha"])
              == (role, report[role]["execution_id"], report[role]["sha"])
              and isinstance(leg["batch_s"], list)
              and all(number(x) for x in leg["batch_s"]) and leg["batch_s"] == elapsed
              and math.isclose(seconds(leg["e2e_s"]), totals[role], rel_tol=5e-16, abs_tol=0),
              "Manifest execution or timings mismatch")
    check(len(queries) == len(keys), "Incomplete exact timing join")
    verdicts = Counter(q["verdict"] for q in queries)
    report.update(
        e2e=difference(totals["main"], totals["pr"], 5),
        batches=[dict(batch=b, **difference(batches["main"][b], batches["pr"][b])) for b in BATCHES],
        mean_query=mean,
        expected_queries=len(keys), matched_queries=len(queries),
        verdict_counts={key: verdicts[key] for key in LABELS},
        queries=queries, top_changes=sorted(queries, key=lambda q: -abs(q["delta_s"]))[:5],
    )
    return report


def inline(value):
    # All dynamic table labels come from the checked pinned inventory.
    # Encode other punctuation too, so this stays safe if labels evolve.
    check(value and value.isprintable(), "Invalid display text")
    return "<code>" + "".join(
        c if c.isascii() and (c.isalnum() or c in " ._-")
        else "&#64;&#8203;" if c == "@" else f"&#{ord(c)};" for c in value
    ) + "</code>"


def seconds_text(value, sign=""):
    # Millisecond display only; report.json keeps the exact values behind every verdict.
    text = f"{value:{sign}.3f}".rstrip("0").rstrip(".")
    return "0" if float(text) == 0 else text


def percent_text(row):
    return "— (main = 0)" if row["delta_pct"] is None else f"{row['delta_pct']:+.1f}%"


def table_row(label, row):
    return (f"| {label} | {seconds_text(row['main_s'])} | {seconds_text(row['pr_s'])} | "
            f"{seconds_text(row['delta_s'], '+')} | {percent_text(row)} | "
            f"{LABELS.get(row.get('verdict'), '—')} |")


def render(r):
    main, pr = r["main"]["sha"], r["pr"]["sha"]
    bench, site = r["bench_sha"], r["site_sha"]
    run, attempt = r["run_id"], r["run_attempt"]
    parquet = f"{BLOBS}/{pr}.parquet"
    view = f"https://openivm.org/benchmark/?data={quote(parquet, safe='')}#openivm/overview?sf=100&role="
    png = {role: f"{BLOBS}/{pr}.{run}.{attempt}.{role}.png" for role in ROLES}
    title = {"main": "Main", "pr": "PR"}
    e2e, merge = r["e2e"], r["delta_merge"]
    parity = ("not checked (validation disabled)" if r["validation_status"] == "not_run"
              else f"passed ({r['validation_mode']} validation)")
    # Show the inventory's shared package prefix once instead of on every query row.
    scope = os.path.commonprefix([q["model_id"] for q in r["queries"]]).rpartition(".")[0]

    def name(q):
        return inline(q["model_id"][len(scope) + 1:] if scope else q["model_id"])

    table = ["| | Main (s) | PR (s) | Δ (s) | Δ % | Advisory |",
             "|---|---:|---:|---:|---:|---|"]
    lines = [
        "<!-- openivm-sf100-report -->",
        f"<!-- run:{run} attempt:{attempt} head:{pr} -->",
        f"## SF100 Spark OpenIVM · E2E {seconds_text(e2e['delta_s'], '+')} s ({percent_text(e2e)}) · "
        f"{LABELS[e2e['verdict']]}", "",
        "**Green check = benchmark and report delivered, not “no regression”.** "
        "One pass per revision (main, then PR, same runner): markers are advisory, not statistical. "
        f"Parity: {parity}.", "",
        *table, table_row("**E2E** (B1+B2+B3)", e2e),
        *(table_row(f"B{b['batch']}", b) for b in r["batches"]),
        table_row(f"Mean query (n={r['matched_queries']})", r["mean_query"]), "",
        f"**{r['matched_queries']}/{r['expected_queries']}** queries matched · "
        + " · ".join(f"{LABELS[k]} **{v}**" for k, v in r["verdict_counts"].items()), "",
        f"[Main live view]({view}main) · [PR live view]({view}pr) · [Main PNG]({png['main']}) · "
        f"[PR PNG]({png['pr']}) · [Paired Parquet]({parquet})", "",
        "### Largest query changes", "", *table,
        *(table_row(f"B{q['batch']} {name(q)}", q) for q in r["top_changes"]),
    ]
    for b in BATCHES:
        items = [q for q in r["queries"] if q["batch"] == b]
        lines.extend(["", f"<details><summary>B{b}: all {len(items)} queries</summary>", "",
                      *table, *(table_row(name(q), q) for q in items), "", "</details>"])
    job = f" · [Job]({r['job_url']})" if r["job_url"] else ""
    lines.extend([
        "", "<details><summary>Method and provenance</summary>", "",
        "- **Workload:** TPC-DI standard SF100; B1/B2/B3 inserts 100%/1%/2% · "
        f"[Configuration]({BENCH}/blob/{bench}/src/.scripts/paired-benchmark.sh) · "
        f"[Model inventory]({BENCH}/blob/{bench}/tools/spark-openivm-model-inventory.json)",
        "- **Method:** one measured pass of main, then PR, on the same runner after a separate vanilla "
        "Spark warm-up that does not warm their JVMs. Both passes use fresh state and the same prepared inputs.",
        f"- **Delta MERGE (both passes):** materializeSource {inline(merge['materialize_source'])} · "
        f"failSourceCachedAfterMaterialization <code>{str(merge['fail_source_cached']).lower()}</code>",
        "- **E2E** sums engine batch wall times, excluding setup, warm-up, rendering and publication. "
        "**Mean query** is over the same model/batch executions, not over percentages.",
        "- **Advisory:** a change must exceed both 15% of main and 1 s per query (5 s for E2E), in either "
        "direction. Equality is within margin; a zero baseline has no percentage verdict. Seconds are "
        "rounded to milliseconds" + (f"; query names omit {inline(scope + '.')}" if scope else "") + ".",
        f"- **Revisions:** [Main `{main[:12]}`]({SOURCE}/commit/{main}) · [PR `{pr[:12]}`]({SOURCE}/commit/{pr}) · "
        f"[Harness `{bench[:12]}`]({BENCH}/commit/{bench}) · [Renderer `{site[:12]}`]({SITE}/commit/{site}) · "
        f"[Workflow attempt]({SOURCE}/actions/runs/{run}/attempts/{attempt})",
        f"- **Runner:** {inline(r['runner'])}{job}",
    ])
    for role in ROLES:
        native = []
        for key, label in (("openivm", "OpenIVM"), ("lpts", "LPTS")):
            sha = r[role]["source_pins"][key]
            repo = r[role]["source_repos"].get(key)
            value = f"{label} `{sha[:12]}`"
            native.append(f"[{value}](https://github.com/{repo}/commit/{sha})" if repo else value)
        lines.append(f"- **{title[role]} native sources:** " + " · ".join(native))
    lines.extend(["", "</details>", "", "### Renderer exports", "",
                  " | ".join(["", *(f"[{title[role]} live view]({view}{role})" for role in ROLES), ""]).strip(),
                  "|---|---|",
                  " | ".join(["", *(f'<img src="{png[role]}" width="410" alt="{title[role]} SF100 overview">'
                                    for role in ROLES), ""]).strip()])
    text = "\n".join(lines)
    check(len(text.encode("utf-8")) <= COMMENT_LIMIT, "Complete report exceeds GitHub's comment budget")
    return text

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("parquet", "inventory", "manifest", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("main", "head", "bench", "site", "run", "attempt"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    try:
        report = analyze(args)
        body = render(report)
        data = json.dumps(report, indent=2, allow_nan=False) + "\n"
        args.out.mkdir(parents=True, exist_ok=True)
        (args.out / "report.json").write_bytes(data.encode("utf-8"))
        (args.out / "comment.md").write_bytes(body.encode("utf-8"))
    except (ValueError, KeyError, TypeError, OSError, ArithmeticError, duckdb.Error) as error:
        # Never echo Parquet contents, arbitrary JSON, SQL or a candidate path.
        detail = str(error) if type(error) is ValueError else type(error).__name__
        parser.exit(1, f"Invalid SF100 comparison: {detail}\n")


if __name__ == "__main__":
    main()
