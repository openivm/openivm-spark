#!/usr/bin/env python3
"""Balance discovered suites and verify the executed shard partition."""

import argparse
from collections import Counter
import json
from pathlib import Path
import statistics
import subprocess
import xml.etree.ElementTree as ET


MODULES = ("ivm-executor", "ivm-common", "ivm-compiler", "ivm-extension", "ivm-autoscaler", "ivm-it")


def reports(root):
    return sorted(report for module in MODULES
                  for report in (root / module / "target").glob("**/test-reports/*.xml"))


def inventory(path):
    names = Path(path).read_text().splitlines()
    if not names or any(not name.strip() for name in names) or len(set(names)) != len(names):
        raise ValueError(f"Empty, blank or duplicate suite inventory: {path}")
    return sorted(names)


def partition(names, weights, count):
    if count < 1 or count > len(names):
        raise ValueError("Shard count must be between 1 and the number of suites")
    if any(not isinstance(value, (int, float)) or not 0 < value < float("inf") for value in weights.values()):
        raise ValueError("Suite durations must be finite positive seconds")
    fallback = statistics.median(weights.values()) if weights else 60
    shards, loads = [[] for _ in range(count)], [0.0] * count
    for name in sorted(names, key=lambda name: (-weights.get(name, fallback), name)):
        shard = min(range(count), key=lambda index: (loads[index], index))
        shards[shard].append(name)
        loads[shard] += weights.get(name, fallback)
    return [sorted(shard) for shard in shards], loads


def write_inventory(path, names):
    Path(path).write_text("".join(f"{name}\n" for name in sorted(names)))


def revision(root):
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()


def plan(root, target, index, count, durations):
    full = inventory(root / "target" / "test-inventory" / f"{target}.txt")
    if not 1 <= index <= count:
        raise ValueError("Shard index must be in 1..count")
    weights = json.loads(Path(durations).read_text())[target]
    shards, loads = partition(full, weights, count)
    output = root / "target" / "test-shards" / target / f"shard-{index}"
    output.mkdir(parents=True, exist_ok=True)
    # A previous local run must never supply evidence for this execution.
    for report in reports(root):
        report.unlink()
    (output / "executed.txt").unlink(missing_ok=True)
    write_inventory(output / "full.txt", full)
    write_inventory(output / "selected.txt", shards[index - 1])
    (output / "manifest.json").write_text(json.dumps({
        "target": target, "index": index, "count": count, "revision": revision(root),
    }, indent=2) + "\n")
    print(f"Shard {index}/{count}: {len(shards[index - 1])}/{len(full)} suites; "
          f"estimated test-case seconds {loads[index - 1]:.1f}")
    return output


def record(root, target, index):
    output = root / "target" / "test-shards" / target / f"shard-{index}"
    selected = inventory(output / "selected.txt")
    (output / "executed.txt").unlink(missing_ok=True)
    executed = []
    for report in reports(root):
        document = ET.parse(report).getroot()
        suites = [document] if document.tag == "testsuite" else list(document.iter("testsuite"))
        for suite in suites:
            if int(suite.get("failures", "0")) or int(suite.get("errors", "0")):
                raise ValueError(f"Failed test report: {report}")
            executed.append(suite.attrib["name"])
    if Counter(executed) != Counter(selected):
        raise ValueError(f"Executed suites differ from selection: "
                         f"missing={sorted((Counter(selected) - Counter(executed)).elements())}, "
                         f"extra={sorted((Counter(executed) - Counter(selected)).elements())}")
    write_inventory(output / "executed.txt", executed)


def aggregate(directory, target, count, expected_revision, output):
    if count < 1:
        raise ValueError("Shard count must be positive")
    expected_dirs = {f"shard-{index}" for index in range(1, count + 1)}
    if {entry.name for entry in directory.iterdir()} != expected_dirs:
        raise ValueError("Missing or unexpected shard artifacts")
    full, union = None, []
    for index in range(1, count + 1):
        shard = directory / f"shard-{index}"
        manifest = json.loads((shard / "manifest.json").read_text())
        if manifest != {"target": target, "index": index, "count": count, "revision": expected_revision}:
            raise ValueError(f"Wrong shard identity or revision: {shard}")
        discovered = inventory(shard / "full.txt")
        if full is not None and full != discovered:
            raise ValueError("Shards discovered different full inventories")
        full = discovered
        selected, executed = inventory(shard / "selected.txt"), inventory(shard / "executed.txt")
        if selected != executed:
            raise ValueError(f"Selected and executed inventories differ: {shard}")
        union.extend(executed)
    if Counter(union) != Counter(full):
        raise ValueError("Shard union must equal the full inventory exactly once")
    output.parent.mkdir(parents=True, exist_ok=True)
    write_inventory(output, full)
    print(f"Verified {len(full)} suites exactly once across {count} {target} shards")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "record", "aggregate"))
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--target", required=True, choices=("spark-3.5", "spark-4.1"))
    parser.add_argument("--index", type=int)
    parser.add_argument("--count", type=int, default=4)
    parser.add_argument("--durations", type=Path, default=Path(__file__).with_name("test-durations.json"))
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    if args.command == "plan":
        plan(args.root, args.target, args.index, args.count, args.durations)
    elif args.command == "record":
        record(args.root, args.target, args.index)
    else:
        aggregate(args.directory, args.target, args.count, revision(args.root),
                  args.root / "target" / "test-inventory" / f"{args.target}.txt")


if __name__ == "__main__":
    main()
