import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time
import zipfile
import launch

HERE = Path(__file__).resolve().parent


def compile_repro(line):
    sv = "2.13.17" if line == "4.1" else "2.12.17"
    base = Path.home() / ".cache/coursier/v1/https/repo1.maven.org/maven2/org/scala-lang"
    compiler = ":".join(str(base / f"{a}/{sv}/{a}-{sv}.jar") for a in ["scala-compiler", "scala-library", "scala-reflect"])
    jars = launch.classpath(line)
    classes = HERE / f"classes-{line}"
    classes.mkdir(exist_ok=True)
    cp = ":".join([str(HERE / f"jars/final-{line}.jar"), *jars])
    subprocess.run([launch.java(line), "-cp", compiler, "scala.tools.nsc.Main", "-classpath", cp, "-d", str(classes),
                    str(HERE / "PreparedIntentHunt.scala")], check=True)
    (HERE / f"classpath-{line}.txt").write_text(":".join(jars))


def phase(a, root, phase_name, epoch):
    cp = ":".join([str(HERE / f"classes-{a.line}"), str(HERE / f"jars/{a.build}-{a.line}.jar"),
                   (HERE / f"classpath-{a.line}.txt").read_text()])
    opts = [x[2:] for x in (launch.REPO / "spark-ext/.sbtopts").read_text().splitlines() if x.startswith("-J--")]
    cmd = [launch.java(a.line), "-Xmx8g", "-XX:ActiveProcessorCount=8", *opts, "-cp", cp,
           "org.openivm.spark.commands.PreparedIntentHunt", str(root), phase_name, a.policy, a.route,
           "clock" if a.clock else "plain", str(epoch), a.recovery_fault, str(a.profile).lower()]
    with (root / f"driver-{epoch}.log").open("w") as out:
        child = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, cwd=launch.REPO,
                                 env={**os.environ, "SPARK_LOCAL_IP": "127.0.0.1",
                                      "OPENIVM_CLI_PATH": str(root / "absent-cli"),
                                      "OPENIVM_EXTENSION_PATH": str(root / "absent-extension")})
        started = time.monotonic()
        killed = False
        while child.poll() is None:
            report = root / f"report-{epoch}.jsonl"
            if report.exists() and '"kind":"kill_ready"' in report.read_text():
                os.kill(child.pid, signal.SIGKILL)
                killed = True
                break
            if time.monotonic() - started > 600:
                os.kill(child.pid, signal.SIGKILL)
                raise RuntimeError(f"Repro timed out; inspect {root.name}")
            time.sleep(0.2)
        receipt = {"phase": phase_name, "exit": child.wait(), "killed": killed}
        events = [json.loads(row) for row in (root / f"report-{epoch}.jsonl").read_text().splitlines()]
        app_id = next(r["applicationId"] for r in events if r["kind"] == "runtime")
        asset = Path(f"/tmp/openivm-assets-{app_id}/openivm.duckdb_extension")
        receipt["extracted_compiler_sha256"] = (hashlib.sha256(asset.read_bytes()).hexdigest() if asset.exists()
                                                  else next((r["sha256"] for r in events if r["kind"] == "compiler"), None))
        assert receipt["extracted_compiler_sha256"] or (a.recovery_fault == "interpass-kill" and phase_name == "recover"), receipt
        (root / f"receipt-{epoch}.json").write_text(json.dumps(receipt))
        print(json.dumps({"case": root.name, **receipt}), flush=True)
    if phase_name == "crash" and not killed:
        raise RuntimeError("Crash barrier was not reached")
    if phase_name != "crash" and receipt["exit"] and not (killed and a.recovery_fault == "interpass-kill"):
        raise RuntimeError("Repro failed before finishing; inspect report")
    return receipt


def main():
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["compile", "run"])
    p.add_argument("--line", default="4.1")
    p.add_argument("--build", default="final")
    p.add_argument("--policy", default="INCREMENTAL STRICT")
    p.add_argument("--route", default="none", choices=["none", "publish", "natural"])
    p.add_argument("--cold", action="store_true")
    p.add_argument("--clock", action="store_true")
    p.add_argument("--repeat", type=int, default=1)
    p.add_argument("--profile", action="store_true")
    p.add_argument("--recovery-fault", default="none",
                   choices=["none", "capture-fail", "write-fail", "interpass-publish", "interpass-kill"])
    a = p.parse_args()
    if a.action == "compile":
        compile_repro(a.line)
        return
    name = f"{a.build}-{a.line}-{a.policy.replace(' ','_')}-{a.route}-{'cold' if a.cold else 'warm'}-{'clock' if a.clock else 'plain'}-{a.repeat}"
    if a.recovery_fault != "none":
        name += f"-{a.recovery_fault}"
    if a.profile:
        name += "-profile"
    root = HERE / "runs" / name
    root.mkdir(parents=True, exist_ok=False)
    phase(a, root, "crash" if a.cold else "warm", 0)
    if a.cold:
        time.sleep(4)
        recovered = phase(a, root, "recover", 1)
        if recovered["killed"]:
            time.sleep(4)
            phase(a, root, "resume", 2)
    records = [json.loads(row) for file in sorted(root.glob("report-*.jsonl")) for row in file.read_text().splitlines()]
    jar = HERE / f"jars/{a.build}-{a.line}.jar"
    with zipfile.ZipFile(jar) as z:
        extensions = [name for name in z.namelist() if name.endswith("/openivm.duckdb_extension")]
        assert len(extensions) == 1, extensions
        extension_sha = hashlib.sha256(z.read(extensions[0])).hexdigest()
    compilers = [r for r in records if r["kind"] == "compiler"]
    assert len(compilers) in ([2, 3] if a.recovery_fault == "interpass-kill" else [2 if a.cold else 1]), compilers
    assert all(r["sha256"] == extension_sha for r in compilers), compilers
    receipts = [json.loads(p.read_text()) for p in root.glob("receipt-*.json")]
    assert all(r["extracted_compiler_sha256"] in [None, extension_sha] for r in receipts), receipts
    summary = {"case": name, "line": a.line, "build": a.build, "policy": a.policy,
               "route": a.route, "cold": a.cold, "clock": a.clock,
               "recovery_fault": a.recovery_fault,
               "jar_sha256": hashlib.sha256(jar.read_bytes()).hexdigest(),
               "bundled_extension_sha256": extension_sha, "compilers": compilers,
               "comparisons": [r for r in records if r["kind"] == "compare"],
               "intents": [{"label": r["label"], "pending": r["pending"] != "none", "version": r["version"]}
                           for r in records if r["kind"] == "intent"],
               "natural": [r for r in records if r["kind"] in ["sibling_published", "sibling_waited", "kill_ready"]],
               "second_pass": [r for r in records if r["kind"].startswith(("second_pass", "interpass"))]}
    if a.profile:
        evidence = next(r for r in records if r["kind"] == "refresh_evidence" and r["label"] == "after_first")
        summary["first_evidence"] = json.loads(evidence["detail"])
        assert summary["first_evidence"]["outcome"] == "incremental_executed", summary["first_evidence"]
    (root / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
