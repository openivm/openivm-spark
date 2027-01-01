import collections
import hashlib
import json
from pathlib import Path
import re
import tarfile

repo = next(p for p in Path(__file__).resolve().parents if (p / "spark-ext").is_dir())
matrix_root = repo / ".temp/publisher-recovery-6b0573e8"
pilot_root = repo / ".temp/stream-errors-6b0573e8"
summaries = sorted(matrix_root.glob("runs/publisher-*/*/summary.json"))
summaries += sorted(pilot_root.glob("runs/publisher-fixed-*/*/summary.json"))
assert len(summaries) == 24, f"Expected completed 24-case matrix, got {len(summaries)}"
coverage = collections.Counter()
cases = []
for path in summaries:
    summary = json.loads(path.read_text())
    key = tuple(summary[k] for k in ["build", "line", "policy", "ending"])
    coverage[key] += 1
    assert summary["cine_refused"] and summary["workaround_exact"], summary
    events = {}
    receipts = {}
    for epoch in range(3):
        events[epoch] = [json.loads(row) for row in (path.parent / f"events-{epoch}.jsonl").read_text().splitlines()]
        receipts[epoch] = json.loads((path.parent / f"receipt-{epoch}.json").read_text())
        receipt = receipts[epoch]
        assert all(x == receipt["bundled_extension_sha256"] for x in receipt["compiler_hashes"]), receipt
        assert not receipt["compiler_extraction_interrupted"]
        assert receipt["exit"] == (-9 if epoch == 1 and summary["ending"] == "kill" else 0), receipt
    assert receipts[0]["compiler_hashes"], "CREATE must use the attested bundled compiler"
    assert all(r["assembly_sha256"] == receipts[0]["assembly_sha256"] for r in receipts.values())
    assert any(e["kind"] == "ordinary_fault" for e in events[1])
    assert any(e["kind"] == "sibling_published_after_failure" for e in events[1])
    intents = [e["detail"] for e in events[2] if e["kind"] == "pending_intent"]
    assert len(intents) == 3 and all(x.startswith("Some(") for x in intents[:2]) and intents[2] == "None", intents
    direct = next(e["detail"] for e in events[2] if e["kind"] == "direct_refresh_exact")
    assert direct == ("parent=true output=true" if summary["build"] == "fixed" else "parent=false output=false"), direct
    begins = [e["detail"] for e in events[2] if e["kind"] == "sql_begin"]
    assert begins[0].startswith("CREATE MATERIALIZED VIEW IF NOT EXISTS default.publisher ")
    assert sum(q == "REFRESH MATERIALIZED VIEW default.publisher" for q in begins) == (
        1 if summary["build"] == "fixed" else 2)
    runtimes = []
    for epoch in range(3):
        text = (path.parent / f"driver-{epoch}.log").read_text(errors="replace")
        spark = re.findall(r"Running Spark version (\S+)", text)
        assert spark == ["4.1.0" if summary["line"] == "4.1" else "3.5.1"]
        runtimes.append({"spark": spark[0], "java": re.findall(r"Java version (\S+)", text)})
    cases.append((path, summary, {"case": path.parent.name, **summary, "first_direct_refresh": direct,
                                "assembly_sha256": receipts[0]["assembly_sha256"], "runtimes": runtimes}))
for build in ["final", "main", "fixed"]:
    for line in ["3.5", "4.1"]:
        for policy in ["STRICT", "AUTO"]:
            for ending in ["clean", "kill"]:
                assert coverage[(build, line, policy, ending)] == 1, coverage

output = repo / ".temp/publisher-cine-evidence"
assert not output.exists(), "Refuse to replace an existing seal"
output.mkdir()
ids = {}


def clean(text, case=None):
    if case:
        text = text.replace(str(case), "<case-root>")
    text = text.replace(str(repo), "<repository>").replace("/home/vscode", "<home>")
    text = text.replace("6b0573e8", "<lane>")
    text = re.sub(r"local-\d+", "<application-id>", text)
    text = re.sub(r"\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b",
                  lambda m: ids.setdefault(m.group(), f"<synthetic-id-{len(ids)+1}>"), text)
    text = re.sub(r"\bopenivm_path\.p_[a-z2-7]+",
                  lambda m: ids.setdefault(m.group(), f"<fixture-binding-{len(ids)+1}>"), text)
    return text


def write(name, text, case=None):
    target = output / name
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(clean(text, case))


for path, summary, _ in cases:
    name = f"{summary['build']}-{summary['line']}-{summary['policy']}-{summary['ending']}"
    for source in [path, *sorted(path.parent.glob("events-*.jsonl")), *sorted(path.parent.glob("receipt-*.json"))]:
        write(Path("cases") / name / source.name, source.read_text(), path.parent)

for name in ["PublisherRecoveryHunt.scala", "DriverHunt.scala", "StreamingErrorHunt.scala",
             "FaultLocalFs.java", "FaultCheckpointFs.java", "launch.py", "PublisherRetry.tla",
             "check_publisher_model.py"]:
    write(Path("repro") / name, (matrix_root / name).read_text())

for label, code in [("current", 12), ("repair-model", 0)]:
    result = json.loads((matrix_root / f"publisher-model-{label}.json").read_text())
    task = result["tasks"][0]
    assert task["exit_code"] == code, task
    log = Path(task["log_path"]).read_text()
    assert ("Invariant RetryDoesNotRefuse is violated" in log) if label == "current" else (
        "Model checking completed. No error has been found." in log)
    write(f"model-{label}.txt", log)

evidence = {
    "revisions": {
        "final": "5695377558e22a82e3ac5c5c01998bd20f982b29",
        "main": "8f3cbb9b5857e993f8d7407683b4f01ac670f4d1",
        "fixed": "50be60197a343ad22918cec19c04e0ab9d116242",
    },
    "settings": {"protocol": "V2", "async": False, "incremental": False,
                 "skipChangeCommits_database": "hunt_inputs"},
    "scope": "Ordinary IOException after publisher backing commit, sibling REFRESH publishes retained intent, clean application exit or PID-specific SIGKILL, fresh local state directory and shared-root restore. No external destination writes.",
    "compiler": "Nonexistent OPENIVM_CLI_PATH and OPENIVM_EXTENSION_PATH before every JVM. Extracted compiler hashed after process exit and matched to its assembly member. A recovery that does not load the compiler records an empty list.",
    "oracle": "Bidirectional EXCEPT ALL; strings encoded as hex, duplicates and nulls retained.",
    "findings": "Identical CINE refuses before REFRESH in all 24 cases. Direct REFRESH before CINE recovers; originals need two because of separate issue754, while its fixed build needs one.",
    "model_scope": "Bounded Specular/TLC contract model. The repair-model is hypothetical, not a validated product fix.",
    "cases": [case for _, _, case in cases],
}
write("evidence.json", json.dumps(evidence, indent=2) + "\n")
write("README.txt", """Publisher CREATE IF NOT EXISTS recovery refusal.
All 24 cases: three exact assemblies, two Spark lines, STRICT/AUTO, clean exit/SIGKILL.
The isolated reproducer is repro/PublisherRecoveryHunt.scala; launch.py compiles it with the helper sources.
Place exact assemblies in jars/{build}-{line}.jar inside a repository devcontainer.
Run launch.py compile --line LINE, then launch.py publisher --build BUILD --line LINE --policy STRICT|AUTO --rounds 2 --seed UNUSED_SEED.
Every JVM receives a different local state directory but the same shared state root.
The failed CINE is observed and recorded, not retried silently. The subsequent direct REFRESH is an explicit workaround probe.
There are no external writes to the destination and no explicit takeover/replacement opt-in.
Raw driver logs are excluded. Exact runtime versions are extracted into evidence.json.
Fixture paths, synthetic table IDs, path-derived catalog identities and application IDs are redacted.
""")

patterns = [
    r"(?i)mdrrahman|mdrakiburrahman|raki-windows|raki-onebox|tenant",
    r"(?i)/workspaces/|/home/vscode|Q:\\|C:\\",
    r"\bopenivm_path\.p_[a-z2-7]+",
    r"(?i)gh[pousr]_[A-Za-z0-9]{15,}|github_pat_|eyJ[A-Za-z0-9_-]{30,}",
    r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
]
for path in output.rglob("*"):
    if path.is_file():
        for pattern in patterns:
            assert not re.search(pattern, path.read_text()), (path.relative_to(output), pattern)
files = sorted(p for p in output.rglob("*") if p.is_file())
(output / "SHA256SUMS").write_text("".join(
    f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(output)}\n" for p in files))
archive = output.with_suffix(".tgz")
with tarfile.open(archive, "w:gz") as tar:
    tar.add(output, arcname=output.name)
with tarfile.open(archive, "r:gz") as tar:
    for row in (output / "SHA256SUMS").read_text().splitlines():
        expected, name = row.split("  ", 1)
        assert hashlib.sha256(tar.extractfile(f"{output.name}/{name}").read()).hexdigest() == expected
print(json.dumps({"archive": str(archive), "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
                  "cases": len(cases), "files": len(files), "bytes": archive.stat().st_size}, indent=2))
