import collections
import hashlib
import json
from pathlib import Path
import re
import tarfile

work = Path(__file__).resolve().parent
repo = next(p for p in work.parents if (p / "spark-ext").is_dir())
out = repo / ".temp/precommit-create-evidence"
assert not out.exists(), "Existing evidence must not be replaced"
summaries = sorted(work.glob("runs/precommit-*/*/summary.json"))
assert len(summaries) == 20, len(summaries)
counts = collections.Counter()
records = []
for path in summaries:
    row = json.loads(path.read_text())
    row.setdefault("boundary", "before-commit")
    control = row["boundary"] == "after-commit"
    counts[(row["build"], row["line"], row["policy"], control)] += 1
    attempts = row["attempts"]
    assert len(attempts) == 5
    if control:
        assert all(s.endswith(" succeeded") for s in attempts), row
    else:
        assert all("Unmarked skipped-input CREATE location" in attempts[i] for i in [0, 3, 4]), row
        assert "TABLE_OR_VIEW_NOT_FOUND" in attempts[1], row
        assert attempts[2] == "drop_if_exists succeeded", row
    receipts = [json.loads((path.parent / f"receipt-{n}.json").read_text()) for n in range(3)]
    assert [r["exit"] for r in receipts] == [0, -9, 0]
    assert receipts[1]["killed"]
    assert len({r["assembly_sha256"] for r in receipts}) == 1
    for r in receipts:
        assert not r["compiler_extraction_interrupted"]
        assert all(h == r["bundled_extension_sha256"] for h in r["compiler_hashes"])
    events = [json.loads(s) for s in (path.parent / "events-2.jsonl").read_text().splitlines()]
    first_sql = next(e["detail"] for e in events if e["kind"] == "sql_begin")
    assert first_sql.startswith("SHOW OPENIVM REFRESH ELIGIBILITY ")
    probe = json.loads(next(e["detail"] for e in events if e["kind"] == "probe"))
    assert probe["result"]["reason"] == "registration_missing"
    if control:
        comparisons = [e for e in events if e["kind"] == "compare"]
        assert len(comparisons) == 3 and all("extra=ArraySeq() missing=ArraySeq()" in e["detail"] or
            "extra=WrappedArray() missing=WrappedArray()" in e["detail"] for e in comparisons), comparisons
    else:
        files = json.loads((path.parent / "uncommitted-files.json").read_text())
        assert any(f["path"].endswith(".parquet") and f["bytes"] > 0 for f in files)
        assert not any(f["path"].endswith(".json") for f in files)
    versions = []
    for n in range(3):
        log = (path.parent / f"driver-{n}.log").read_text(errors="replace")
        v = re.findall(r"Running Spark version (\S+)", log)
        assert v == ["4.1.0" if row["line"] == "4.1" else "3.5.1"], v
        versions.append(v[0])
    records.append({**row, "assembly_sha256": receipts[0]["assembly_sha256"], "runtimes": versions})
for build in ["final", "main"]:
    for line in ["3.5", "4.1"]:
        for policy in ["STRICT", "AUTO"]:
            assert counts[(build, line, policy, False)] == 2, counts
        assert counts[(build, line, "STRICT", True)] == 1

out.mkdir()
ids = {}


def clean(text, case=None):
    if case:
        text = text.replace(str(case), "<case-root>")
    text = text.replace(str(repo), "<repository>").replace("/home/vscode", "<home>")
    text = text.replace("6b0573e8", "<lane>")
    text = re.sub(r"local-\d+", "<application-id>", text)
    text = re.sub(r"\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b",
                  lambda m: ids.setdefault(m.group(), f"<synthetic-id-{len(ids)+1}>"), text)
    return re.sub(r"\bopenivm_path\.p_[a-z2-7]+",
                  lambda m: ids.setdefault(m.group(), f"<fixture-binding-{len(ids)+1}>"), text)


def write(name, text, case=None):
    target = out / name
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(clean(text, case))


for path in summaries:
    row = json.loads(path.read_text())
    label = f"{row['build']}-{row['line']}-{row['policy']}-{row['seed']}"
    sources = [path, path.parent / "uncommitted-files.json"]
    for pattern in ["events-*.jsonl", "receipt-*.json", "fault-*.txt"]:
        sources.extend(sorted(path.parent.glob(pattern)))
    for source in sources:
        write(Path("cases") / label / source.name, source.read_text(), path.parent)

natural = repo / ".temp/production-probe-6b0573e8"
for path in sorted(natural.glob("runs/createcrash-*/*/summary.json")):
    row = json.loads(path.read_text())
    assert not row["exact"] and row["seed"] in [94200, 94300], row
    for source in [path, *path.parent.glob("events-*.jsonl"), *path.parent.glob("receipt-*.json")]:
        write(Path("concurrent-discovery") / str(row["seed"]) / source.name, source.read_text(), path.parent)

for name in ["DriverHunt.scala", "FaultLocalFs.java", "FaultCheckpointFs.java", "StreamingErrorHunt.scala",
             "PublisherRecoveryHunt.scala", "launch.py", "PrecommitCreate.tla", "check_precommit_model.py"]:
    write(Path("repro") / name, (work / name).read_text())
for name, code in [("precommit", 12), ("committed-control", 0)]:
    task = json.loads((work / f"precommit-model-{name}.json").read_text())["tasks"][0]
    assert task["exit_code"] == code
    log = Path(task["log_path"]).read_text()
    expected = "Invariant OriginalCreateCanRecover is violated" if code else "No error has been found"
    assert expected in log
    write(f"model-{name}.txt", log)
write("evidence.json", json.dumps({
    "revisions": {"final": "5695377558e22a82e3ac5c5c01998bd20f982b29",
                  "main": "8f3cbb9b5857e993f8d7407683b4f01ac670f4d1",
                  "concurrent_discovery": "50be60197a343ad22918cec19c04e0ab9d116242"},
    "settings": {"format": "V2", "async": False, "incremental": False,
                 "skipChangeCommits_database": "hunt_inputs", "managedTablesRoot": "unset"},
    "compiler": "Every JVM uses nonexistent CLI/extension overrides, preventing installed compiler preference. Assembly member hashes and any post-exit extracted hashes are recorded; an empty list means this driver did not extract it.",
    "scope": "16 precommit failures; four postcommit controls recover exact duplicate-preserving rows. Two concurrent 30-view discovery cases reproduced on the refresh-recovery fixed build. Not a wrong-result or Fabric-native claim.",
    "excluded": "Four malformed AUTO fixture attempts were stopped before the fault and have no summary; excluded.",
    "model_scope": "Bounded Specular/TLC model of the observed CREATE ownership and retry contract, not an independent product proof.",
    "cases": records}, indent=2))
write("README.txt", """Skipped-input CREATE precommit crash recovery.
Sixteen minimized failures: two independent runs per final/main x Spark 3.5/4.1 x STRICT/AUTO.
Four controls move the kill to the committed-data boundary; all recover exactly.
Source rows are (7,true),(7,true),(8,false); expected view rows are (7),(7).
No external data changes, publisher, source mutation or second application writer is needed.
The filesystem shim closes one owned MV Parquet output, pauses before returning to the Delta write,
then the supervisor kills that exact JVM PID. There is no committed Delta version.
Recovery uses a fresh local state directory and the original shared root/metastore.
The first SQL is the production eligibility probe with its MD5 query hash.
DROP IF EXISTS reports success, but CINE and CREATE OR REPLACE still refuse the same location.
Place exact assemblies in jars/{build}-{line}.jar inside the repository devcontainer.
Run launch.py compile --line LINE, then launch.py precommit --build BUILD --line LINE
--policy STRICT|AUTO --rounds 2 --seed UNUSED. Add --operation-fault committed-control for the control.
Raw JVM logs are excluded; parsed runtime versions are in evidence.json.
Fixture paths, synthetic IDs and path-derived catalog identities are redacted.
No automated repair that deletes uncertain files was attempted.
""")
patterns = [
    r"(?i)mdrrahman|mdrakiburrahman|raki-windows|raki-onebox|tenant",
    r"(?i)/workspaces/|/home/vscode|Q:\\|C:\\",
    r"\bopenivm_path\.p_[a-z2-7]+",
    r"(?i)gh[pousr]_[A-Za-z0-9]{15,}|github_pat_|eyJ[A-Za-z0-9_-]{30,}",
    r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
]
files = sorted(p for p in out.rglob("*") if p.is_file())
for path in files:
    for pattern in patterns:
        assert not re.search(pattern, path.read_text()), (path.relative_to(out), pattern)
(out / "SHA256SUMS").write_text("".join(
    f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(out)}\n" for p in files))
archive = out.with_suffix(".tgz")
with tarfile.open(archive, "w:gz") as tar:
    tar.add(out, arcname=out.name)
with tarfile.open(archive) as tar:
    for row in (out / "SHA256SUMS").read_text().splitlines():
        digest, name = row.split("  ", 1)
        assert hashlib.sha256(tar.extractfile(f"{out.name}/{name}").read()).hexdigest() == digest
print(json.dumps({"archive": str(archive), "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
                  "cases": len(records), "files": len(files), "bytes": archive.stat().st_size}))
