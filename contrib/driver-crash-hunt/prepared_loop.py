import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import time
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
           "clock" if a.clock else "plain", str(epoch)]
    with (root / f"driver-{epoch}.log").open("w") as out:
        child = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, cwd=launch.REPO,
                                 env={**os.environ, "SPARK_LOCAL_IP": "127.0.0.1"})
        started = time.monotonic()
        killed = False
        while child.poll() is None:
            report = root / f"report-{epoch}.jsonl"
            if phase_name == "crash" and report.exists() and '"kind":"kill_ready"' in report.read_text():
                os.kill(child.pid, signal.SIGKILL)
                killed = True
                break
            if time.monotonic() - started > 600:
                os.kill(child.pid, signal.SIGKILL)
                raise RuntimeError(f"Repro timed out; inspect {root.name}")
            time.sleep(0.2)
        receipt = {"phase": phase_name, "exit": child.wait(), "killed": killed}
        (root / f"receipt-{epoch}.json").write_text(json.dumps(receipt))
        print(json.dumps({"case": root.name, **receipt}), flush=True)
    if phase_name == "crash" and not killed:
        raise RuntimeError("Crash barrier was not reached")
    if phase_name != "crash" and receipt["exit"]:
        raise RuntimeError("Repro failed before finishing; inspect report")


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
    a = p.parse_args()
    if a.action == "compile":
        compile_repro(a.line)
        return
    name = f"{a.build}-{a.line}-{a.policy.replace(' ','_')}-{a.route}-{'cold' if a.cold else 'warm'}-{'clock' if a.clock else 'plain'}-{a.repeat}"
    root = HERE / "runs" / name
    root.mkdir(parents=True, exist_ok=False)
    phase(a, root, "crash" if a.cold else "warm", 0)
    if a.cold:
        time.sleep(4)
        phase(a, root, "recover", 1)
    records = [json.loads(row) for file in sorted(root.glob("report-*.jsonl")) for row in file.read_text().splitlines()]
    summary = {"case": name, "line": a.line, "build": a.build, "policy": a.policy,
               "route": a.route, "cold": a.cold, "clock": a.clock,
               "comparisons": [r for r in records if r["kind"] == "compare"],
               "intents": [{"label": r["label"], "pending": r["pending"] != "none", "version": r["version"]}
                           for r in records if r["kind"] == "intent"],
               "natural": [r for r in records if r["kind"] in ["sibling_published", "sibling_waited", "kill_ready"]]}
    (root / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
