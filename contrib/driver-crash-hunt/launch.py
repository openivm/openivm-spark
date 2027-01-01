import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import re
import signal
import subprocess
import time
import zipfile

HERE = Path(__file__).resolve().parent
REPO = next(p for p in HERE.parents if (p / "spark-ext").is_dir())


def classpath(line):
    target = "spark-4.1-antlr-4.13.1" if line == "4.1" else "spark-3.5-antlr-4.9.3"
    export = REPO / f"spark-ext/ivm-extension/target/{target}/streams/compile/dependencyClasspath/_global/streams/export"
    jars = [p for p in export.read_text().strip().split(":") if p.endswith(".jar")]
    cache = Path.home() / ".cache/coursier/v1/https/repo1.maven.org/maven2"
    version = "4.1.0" if line == "4.1" else "3.5.1"
    scala = "2.13" if line == "4.1" else "2.12"
    for artifact in ["spark-hive", "spark-hive-thriftserver"]:
        jars.extend(str(p) for p in (cache / f"org/apache/spark/{artifact}_{scala}/{version}").glob("*.jar"))
    # Hive runtime dependencies are already pinned and pre-provisioned in the image.
    for family in ["org/apache/hive", "org/apache/derby", "org/apache/thrift", "org/datanucleus", "javax/jdo",
                   "org/apache/jdo", "org/antlr", "joda-time", "org/apache/curator", "org/apache/zookeeper"]:
        for p in (cache / family).rglob("*.jar"):
            if family == "org/apache/derby" and (("10.16" in str(p)) != (line == "4.1")):
                continue
            if str(p) not in jars:
                jars.append(str(p))
    return jars


def java(line):
    return f"/opt/java/{'jdk-21' if line == '4.1' else 'jdk-17'}/bin/java"


def compile_driver(line):
    jars = classpath(line)
    sv = "2.13.17" if line == "4.1" else "2.12.17"
    cache = Path.home() / ".cache/coursier/v1/https/repo1.maven.org/maven2/org/scala-lang"
    compiler = [str(cache / f"{a}/{sv}/{a}-{sv}.jar") for a in ["scala-compiler", "scala-library", "scala-reflect"]]
    classes = HERE / f"classes-{line}"
    classes.mkdir(exist_ok=True)
    cp = ":".join([str(HERE / f"jars/final-{line}.jar")] + jars)
    javac = str(Path(java(line)).with_name("javac"))
    subprocess.run([javac, "-cp", cp, "-d", str(classes),
                    str(HERE / "FaultLocalFs.java"), str(HERE / "FaultCheckpointFs.java")], check=True)
    subprocess.run([java(line), "-cp", ":".join(compiler), "scala.tools.nsc.Main", "-classpath", cp,
                    "-d", str(classes), str(HERE / "DriverHunt.scala"),
                    str(HERE / "StreamingErrorHunt.scala"), str(HERE / "PublisherRecoveryHunt.scala")], check=True)
    (HERE / f"classpath-{line}.txt").write_text(":".join(jars))


def driver(root, epoch, mode, build, line, seed, fmt, views, threads, kill, fault="none",
           operation_fault="none", ending="clean", publication_admission="parity", recovery_route="always-create"):
    root.mkdir(parents=True, exist_ok=True)
    event_path = root / f"events-{epoch}.jsonl"
    log_path = root / f"driver-{epoch}.log"
    cp = ":".join([str(HERE / f"classes-{line}"), str(HERE / f"jars/{build}-{line}.jar"),
                   (HERE / f"classpath-{line}.txt").read_text()])
    opts = [p[2:] for p in (REPO / "spark-ext/.sbtopts").read_text().splitlines() if p.startswith("-J--")]
    cmd = [java(line), "-Xmx12g", "-XX:ActiveProcessorCount=12", f"-Dhunt.fault={fault}", *opts, "-cp", cp,
           "org.openivm.spark.commands.DriverHunt", str(root), str(epoch), mode, str(seed), fmt, str(views), str(threads),
           operation_fault, ending, publication_admission, recovery_route]
    rng = random.Random(seed)
    chosen = rng.randint(1, max(12, 2 * views + 4))
    deadline = None
    with log_path.open("w") as log:
        proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=REPO,
                                env={**os.environ, "SPARK_LOCAL_IP": "127.0.0.1",
                                     "OPENIVM_CLI_PATH": str(root / "absent-cli"),
                                     "OPENIVM_EXTENSION_PATH": str(root / "absent-extension")})
        receipt = {"pid": proc.pid, "epoch": epoch, "mode": mode, "seed": seed, "build": build, "line": line,
                   "recovery_route": recovery_route}
        (root / "active.json").write_text(json.dumps(receipt))
        started = time.monotonic()
        while proc.poll() is None:
            events = []
            if event_path.exists():
                for row in event_path.read_text().splitlines():
                    try:
                        events.append(json.loads(row))
                    except json.JSONDecodeError:
                        pass  # The live writer may not have completed its last line.
            if kill == "barrier" and any(e["kind"] == "barrier" for e in events):
                deadline = time.monotonic()
            if kill == "fault" and (root / f"fault-{epoch}.txt").exists():
                deadline = time.monotonic()
            if kill == "random" and deadline is None:
                ready = next((i for i, e in enumerate(events) if e["kind"] == "ready"), None)
                if ready is not None and sum(e["kind"] == "sql_begin" for e in events[ready:]) >= chosen:
                    deadline = time.monotonic() + rng.uniform(0.05, 3.0)
            if deadline is not None and time.monotonic() >= deadline:
                os.kill(proc.pid, signal.SIGKILL)
                receipt.update(killed=True, observed_events=len(events), elapsed=time.monotonic() - started)
                break
            if time.monotonic() - started > 2400:
                os.kill(proc.pid, signal.SIGKILL)
                receipt["timeout"] = True
                break
            time.sleep(0.2)
        receipt["exit"] = proc.wait()
    with zipfile.ZipFile(HERE / f"jars/{build}-{line}.jar") as jar:
        expected = hashlib.sha256(jar.read("openivm-native/openivm.duckdb_extension")).hexdigest()
    completed_events = [json.loads(row) for row in event_path.read_text().splitlines()]
    application = next(e["detail"].split()[-1] for e in completed_events if e["kind"] == "runtime")
    asset = Path(f"/tmp/openivm-assets-{application}/openivm.duckdb_extension")
    compilers = [hashlib.sha256(asset.read_bytes()).hexdigest()] if asset.exists() else []
    assert all(sha == expected for sha in compilers) or receipt.get("killed"), compilers
    receipt.update(bundled_extension_sha256=expected, compiler_hashes=compilers, kill_after_sql=chosen)
    receipt["compiler_extraction_interrupted"] = any(sha != expected for sha in compilers)
    receipt["assembly_sha256"] = hashlib.sha256((HERE / f"jars/{build}-{line}.jar").read_bytes()).hexdigest()
    (root / f"receipt-{epoch}.json").write_text(json.dumps(receipt, indent=2))
    sync = root / "sync"
    if sync.exists():
        files = [p for p in sync.rglob("*") if p.is_file()]
        (root / f"storage-{epoch}.json").write_text(json.dumps({
            "files": len(files), "bytes": sum(p.stat().st_size for p in files),
            "names": sorted(str(p.relative_to(sync)) for p in files)}, indent=2))
    print(json.dumps(receipt), flush=True)
    return receipt


def inspect_probe_recovery(case, view_count, published_count, baseline_registered, exact):
    events = [json.loads(row) for row in (case / "events-2.jsonl").read_text().splitlines()]
    probes = [json.loads(e["detail"]) for e in events if e["kind"] == "probe"]
    states = {}
    for e in events:
        if e["kind"] == "probe_observed_state":
            match = re.fullmatch(r"(\S+) (\S+) registered=(true|false) public_present=(true|false)", e["detail"])
            assert match, e
            phase, view, registered, present = match.groups()
            states[(phase, view)] = (registered == "true", present == "true")
    signals = []
    for p in probes:
        state = states.get((p["phase"], p["view"]))
        if state is None:
            continue
        registered, present = state
        reason = p["result"]["reason"]
        if (reason == "public_relation_missing" and present) or (
                reason == "registration_missing" and (registered or (present and baseline_registered))):
            signals.append({"phase": p["phase"], "view": p["view"], "reason": reason,
                            "registered": registered, "public_present": present})
    if exact:
        sql = [e["detail"] for e in events if e["kind"] == "sql_begin"]
        assert sql[0].startswith("SHOW OPENIVM REFRESH ELIGIBILITY "), sql[0]
        assert sum(p["phase"].startswith("cold_initial_") for p in probes) == view_count
        assert sum(p["phase"] in ["materialization", "stream_materialization"] for p in probes) == view_count
        assert sum(e["kind"] == "query_hash_check" for e in events) == view_count
        refreshes = [q for q in sql if q.startswith("REFRESH MATERIALIZED VIEW ")]
        assert len(refreshes) == view_count and len(set(refreshes)) == view_count, refreshes
        assert all(re.fullmatch(r"REFRESH MATERIALIZED VIEW default\.\w+", q) for q in refreshes), refreshes
        assert sum(e["kind"] == "compare" for e in events) == view_count + published_count
    return {"probe_count": len(probes), "probe_route_signals": signals}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["compile", "control", "campaign", "faults", "partial", "streams", "publisher",
                                     "createcrash", "precommit"])
    p.add_argument("--line", default="4.1")
    p.add_argument("--build", default="final")
    p.add_argument("--format", default="v2")
    p.add_argument("--seed", type=int, default=717)
    p.add_argument("--views", type=int, default=30)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--rounds", type=int, default=100)
    p.add_argument("--resume", action="store_true")
    p.add_argument("--operation-fault", default="random")
    p.add_argument("--policy", choices=["STRICT", "AUTO"], default="STRICT")
    p.add_argument("--recovery-route", choices=["probe", "always-create"], default="probe")
    a = p.parse_args()
    if a.action == "compile":
        compile_driver(a.line)
        return
    root = HERE / f"runs/{a.action}-{a.build}-{a.line}-{a.format}-{a.seed}"
    if (root / "active.json").exists() and not a.resume:
        raise SystemExit(f"Existing campaign receipt requires reconciliation: {root}")
    def run(epoch, mode, kill, seed, fault="none"):
        return driver(root, epoch, mode, a.build, a.line, seed, a.format, a.views, a.threads, kill, fault,
                      recovery_route=a.recovery_route)
    if a.action == "precommit":
        committed_control = a.operation_fault == "committed-control"
        for n in range(a.rounds):
            case = root / f"{a.seed+n}-{a.policy}"
            if case.exists():
                raise RuntimeError(f"Existing case requires reconciliation: {case}")
            for epoch, mode in enumerate(["precommit-seed", "precommit-write", "precommit-recover"]):
                receipt = driver(case, epoch, mode, a.build, a.line, a.seed+n, a.format, 1, 2,
                                 ("barrier" if committed_control else "fault") if epoch == 1 else "none",
                                 fault=("create-committed-kill" if committed_control else
                                        "create-precommit-kill") if epoch == 1 else "none",
                                 operation_fault=a.policy, recovery_route="probe")
                if epoch == 1:
                    assert receipt.get("killed"), receipt
                    target = case / "warehouse/_ivm/views/default/precommit_mv"
                    files = list(target.rglob("*"))
                    assert any(p.suffix == ".parquet" and p.stat().st_size > 0 for p in files)
                    assert bool(list((target / "_delta_log").glob("*.json"))) == committed_control
                    (case / "uncommitted-files.json").write_text(json.dumps([
                        {"path": str(p.relative_to(target)), "bytes": p.stat().st_size,
                         "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
                        for p in files if p.is_file()], indent=2))
                    time.sleep(4)
                else:
                    assert receipt["exit"] == 0, receipt
            events = [json.loads(e) for e in (case / "events-2.jsonl").read_text().splitlines()]
            result = {"seed": a.seed+n, "build": a.build, "line": a.line, "policy": a.policy,
                      "boundary": "after-commit" if committed_control else "before-commit",
                      "attempts": [e["detail"] for e in events if e["kind"] == "recovery_attempt"]}
            assert len(result["attempts"]) == 5, result
            (case / "summary.json").write_text(json.dumps(result, indent=2))
            print(json.dumps(result), flush=True)
        return
    if a.action == "createcrash":
        assert a.build == "fixed"
        for n in range(a.rounds):
            if (HERE / "stop-after-round").exists():
                return
            seed = a.seed + n
            case = root / f"{seed}-first-create-kill"
            if case.exists():
                raise RuntimeError(f"Existing case requires reconciliation: {case}")
            for epoch, mode in enumerate(["seed", "create-stop", "recover"]):
                receipt = driver(case, epoch, mode, a.build, a.line, seed, a.format, a.views, a.threads,
                                 "barrier" if epoch == 1 else "none", publication_admission="replace",
                                 recovery_route=a.recovery_route)
                if epoch == 0:
                    assert receipt["exit"] == 0, receipt
                elif epoch == 1:
                    assert receipt.get("killed"), receipt
                    time.sleep(4)
            result = {"seed": seed, "fault": "first-create-data-write-sigkill",
                      "recovery_route": a.recovery_route, "exact": receipt["exit"] == 0}
            if a.recovery_route == "probe":
                parents = max(1, a.views // 3)
                result.update(inspect_probe_recovery(case, a.views, len(range(0, parents, 3)),
                                                    False, result["exact"]))
            (case / "summary.json").write_text(json.dumps(result, indent=2))
            print(json.dumps(result), flush=True)
            if not result["exact"] or result.get("probe_route_signals"):
                return
        return
    if a.action == "publisher":
        for n in range(a.rounds):
            ending = "kill" if n % 2 else "clean"
            seed = a.seed + n
            case = root / f"{seed}-{a.policy}-{ending}"
            if case.exists():
                raise RuntimeError(f"Existing case requires reconciliation: {case}")
            for epoch, mode in enumerate(["publisher-seed", "publisher-partial", "publisher-recover"]):
                kill = "barrier" if epoch == 1 and ending == "kill" else "none"
                result = driver(case, epoch, mode, a.build, a.line, seed, a.format, 3, a.threads,
                                kill, operation_fault=a.policy, ending=ending)
                assert result.get("killed", False) if kill == "barrier" else result["exit"] == 0, result
                if epoch == 1:
                    events = [json.loads(row) for row in (case / "events-1.jsonl").read_text().splitlines()]
                    assert any(e["kind"] == "ordinary_fault" for e in events)
                    assert any(e["kind"] == "sibling_published_after_failure" for e in events)
                    time.sleep(4)
            events = [json.loads(row) for row in (case / "events-2.jsonl").read_text().splitlines()]
            summary = {"seed": seed, "build": a.build, "line": a.line, "policy": a.policy, "ending": ending,
                       "cine_refused": any(e["kind"] == "cine_refused" for e in events),
                       "workaround_exact": any(e["kind"] == "workaround_exact" for e in events)}
            (case / "summary.json").write_text(json.dumps(summary, indent=2))
            print(json.dumps(summary), flush=True)
        return
    if a.action == "streams":
        assert a.build == "fixed", "This campaign requires the recovery second pass"
        points = ["stream-before-offset", "stream-after-offset", "stream-before-commit", "stream-after-commit"]
        random.Random(a.seed).shuffle(points)
        for n in range(a.rounds):
            if (HERE / "stop-after-round").exists():
                return
            point = points[n % len(points)] if a.operation_fault == "random" else a.operation_fault
            assert point in points, point
            ending = "kill" if (n + n // len(points)) % 2 else "clean"
            seed = a.seed + n
            case = root / f"{seed}-{point}-{ending}"
            if case.exists():
                raise RuntimeError(f"Existing case requires reconciliation: {case}")
            baseline = driver(case, 0, "stream-seed", a.build, a.line, seed, a.format, 3, a.threads, "none",
                              recovery_route=a.recovery_route)
            if baseline["exit"]:
                raise RuntimeError(f"Streaming baseline failed: {case.name}")
            interrupted = driver(case, 1, "stream-partial", a.build, a.line, seed, a.format, 3, a.threads,
                                 "barrier" if ending == "kill" else "none", operation_fault=point, ending=ending,
                                 recovery_route=a.recovery_route)
            events = [json.loads(row) for row in (case / "events-1.jsonl").read_text().splitlines()]
            assert any(e["kind"] == "ordinary_fault" for e in events), case.name
            assert any(e["kind"] == "sibling_published_after_failure" for e in events), case.name
            assert interrupted.get("killed", False) if ending == "kill" else interrupted["exit"] == 0
            time.sleep(4)
            recovered = driver(case, 2, "stream-recover", a.build, a.line, seed, a.format, 3, a.threads, "none",
                               recovery_route=a.recovery_route)
            result = {"seed": seed, "fault": point, "ending": ending, "exact": recovered["exit"] == 0,
                      "recovery_route": a.recovery_route}
            if a.recovery_route == "probe":
                result.update(inspect_probe_recovery(case, 3, 1, True, result["exact"]))
            (case / "summary.json").write_text(json.dumps(result, indent=2))
            print(json.dumps(result), flush=True)
            if not result["exact"] or result.get("probe_route_signals"):
                return
        return
    if a.action == "partial":
        assert a.build == "fixed", "This campaign requires the build containing the recovery second pass"
        points = ["refresh-after-write", "create-after-write", "publication-before-commit",
                  "publication-after-commit", "refresh-before-publication", "after-retained-retire"]
        random.Random(a.seed).shuffle(points)
        for n in range(a.rounds):
            if (HERE / "stop-after-round").exists():
                return
            point = points[n % len(points)] if a.operation_fault == "random" else a.operation_fault
            assert point in points, point
            ending = "kill" if (n + n // len(points)) % 2 else "clean"
            seed = a.seed + n
            admission = "replace" if point == "create-after-write" else "parity"
            case = root / f"{seed}-{point}-{ending}"
            if case.exists():
                raise RuntimeError(f"Existing case requires reconciliation: {case}")
            baseline = driver(case, 0, "seed" if point == "create-after-write" else "recover",
                              a.build, a.line, seed, a.format, a.views, a.threads, "none",
                              publication_admission=admission, recovery_route=a.recovery_route)
            if baseline["exit"]:
                raise RuntimeError(f"Baseline failed: {case.name}")
            interrupted = driver(case, 1, "partial", a.build, a.line, seed, a.format, a.views, a.threads,
                                 "barrier" if ending == "kill" else "none",
                                 operation_fault=point, ending=ending, publication_admission=admission,
                                 recovery_route=a.recovery_route)
            events = [json.loads(row) for row in (case / "events-1.jsonl").read_text().splitlines()]
            assert any(e["kind"] == "ordinary_fault" for e in events), case.name
            assert any(e["kind"] == "sibling_published_after_failure" for e in events), case.name
            assert interrupted.get("killed", False) if ending == "kill" else interrupted["exit"] == 0
            time.sleep(4)
            recovered = driver(case, 2, "recover", a.build, a.line, seed, a.format, a.views, a.threads, "none",
                               publication_admission=admission, recovery_route=a.recovery_route)
            result = {"seed": seed, "fault": point, "ending": ending, "publication_admission": admission,
                      "exact": recovered["exit"] == 0, "recovery_route": a.recovery_route}
            if a.recovery_route == "probe":
                parents = max(1, a.views // 3)
                result.update(inspect_probe_recovery(case, a.views, len(range(0, parents, 3)),
                                                    point != "create-after-write", result["exact"]))
            (case / "summary.json").write_text(json.dumps(result, indent=2))
            print(json.dumps(result), flush=True)
            if not result["exact"] or result.get("probe_route_signals"):
                return
        return
    if a.action == "control":
        first = run(0, "control-create", "barrier", a.seed)
        if not first.get("killed"):
            raise SystemExit("Control did not reach a real kill barrier")
        time.sleep(4)
        result = run(1, "control-recover", "none", a.seed)
        events = (root / "events-1.jsonl").read_text()
        found = result["exit"] != 0 and "OPENIVM_CREATE_NOT_ADOPTED" in events and "Missing the original CREATE proof" in events
        summary = {"positive_control_717": found, "build": a.build, "recovery_exit": result["exit"]}
        (root / "summary.json").write_text(json.dumps(summary, indent=2))
        print(json.dumps(summary), flush=True)
        return
    if a.action == "faults":
        base = run(0, "recover", "none", a.seed)
        if base["exit"]:
            raise SystemExit("Fault campaign baseline failed")
        cases = ["upload-kill", "partial", "timeout-after", "503", "old-listing", "refresh-stop", "restore-kill"]
        for n, fault in enumerate(cases):
            mode = "refresh-stop" if fault == "refresh-stop" else "build"
            kill = "barrier" if fault == "refresh-stop" else ("fault" if fault.endswith("-kill") else "none")
            first = run(1+2*n, mode, kill, a.seed+n, fault)
            if kill != "none" and not first.get("killed"):
                raise SystemExit(f"Requested fault boundary not reached: {fault}")
            time.sleep(4)
            recovery = run(2+2*n, "recover", "none", a.seed+n)
            print(json.dumps({"fault": fault, "injected": (root / f"fault-{1+2*n}.txt").exists(),
                              "recovered_exact": recovery["exit"] == 0}), flush=True)
            if recovery["exit"]:
                return
        return
    for n in range(a.rounds):
        if (HERE / "stop-after-round").exists():
            return
        first = run(2*n, "build", "random", a.seed+n)
        if not first.get("killed"):
            raise SystemExit("Build ended before requested random kill; inspect receipt")
        time.sleep(4)
        recovery = run(2*n+1, "recover", "none", a.seed+n)
        if recovery["exit"]:
            print(json.dumps({"finding": True, "seed": a.seed+n, "root": str(root)}), flush=True)
            return
        print(json.dumps({"round": n, "recovered_exact": True}), flush=True)


if __name__ == "__main__":
    main()
