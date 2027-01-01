import argparse
import json
from pathlib import Path
import subprocess
import sys

here = Path(__file__).resolve().parent
p = argparse.ArgumentParser()
p.add_argument("--line", required=True)
p.add_argument("--build", required=True)
a = p.parse_args()
cases = [
    ("none", False, False, 1), ("none", False, False, 2),
    ("publish", True, False, 1), ("publish", True, False, 2),
    ("publish", True, True, 1),
    ("none", True, False, 1), ("natural", True, False, 1),
]
for policy in ["INCREMENTAL STRICT", "AUTO"]:
    for route, cold, clock, repeat in cases:
        name = f"{a.build}-{a.line}-{policy.replace(' ', '_')}-{route}-{'cold' if cold else 'warm'}-{'clock' if clock else 'plain'}-{repeat}"
        summary = here / "runs" / name / "summary.json"
        if not summary.exists():
            command = [sys.executable, str(here / "prepared_loop.py"), "run", "--line", a.line,
                       "--build", a.build, "--policy", policy, "--route", route, "--repeat", str(repeat)]
            if cold:
                command.append("--cold")
            if clock:
                command.append("--clock")
            with (here / f"{name}.log").open("w") as log:
                subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
        s = json.loads(summary.read_text())
        assert s["compilers"] and all(c["sha256"] == s["bundled_extension_sha256"] for c in s["compilers"])
        comparisons = {c["label"]: c for c in s["comparisons"]}
        stale = a.build != "fixed" and (not cold or route == "publish")
        for label in ["after_first", "same_run_peer", "same_run_child", "after_second"]:
            c = comparisons[label]
            mismatch = c["missing"] != "[]" or c["extra"] != "[]"
            assert mismatch == (stale and label in ["after_first", "same_run_child"]), (name, label, c)
        restored = next(i["pending"] for i in s["intents"] if i["label"] == "before_B")
        assert restored == (not cold or route == "publish"), (name, s["intents"])
        if route == "natural":
            assert any(x["kind"] == "sibling_published" and x["while_parent_paused"] == "true" for x in s["natural"])
        print(json.dumps({"case": name, "stale_first": stale, "compiler_verified": True}), flush=True)
print("MATRIX COMPLETE", a.build, a.line, flush=True)
