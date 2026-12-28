import importlib.util
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location("shards", Path(__file__).resolve().parents[1] / "test-shards.py")
shards = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shards)


class ShardTests(unittest.TestCase):
    def test_plan_removes_previous_execution_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            full = root / "target/test-inventory/spark-3.5.txt"
            full.parent.mkdir(parents=True)
            shards.write_inventory(full, ["a.Suite", "b.Suite"])
            weights = root / "durations.json"
            weights.write_text('{"spark-3.5": {"a.Suite": 100}}')
            reports = root / "ivm-extension/target/spark-3.5-antlr-4.9.3/test-reports"
            reports.mkdir(parents=True)
            stale = reports / "TEST-old.xml"
            stale.write_text('<testsuite name="a.Suite"/>')
            evidence = root / "target/test-shards/spark-3.5/shard-1"
            evidence.mkdir(parents=True)
            (evidence / "executed.txt").write_text("a.Suite\n")
            with patch.object(shards, "revision", return_value="head"), redirect_stdout(io.StringIO()):
                shards.plan(root, "spark-3.5", 1, 2, weights)
            self.assertFalse(stale.exists())
            self.assertFalse((evidence / "executed.txt").exists())
            self.assertEqual((evidence / "full.txt").read_text(), full.read_text())
            self.assertEqual((evidence / "selected.txt").read_text(), "a.Suite\n")

    def test_balances_long_suites_and_keeps_new_suites(self):
        names = ["slow", "medium", "small", "new"]
        actual, loads = shards.partition(names, {"slow": 100, "medium": 60, "small": 40}, 2)
        self.assertEqual(actual, [["slow", "small"], ["medium", "new"]])
        self.assertEqual(loads, [140, 120])
        self.assertEqual(shards.partition(list(reversed(names)), {"slow": 100, "medium": 60, "small": 40}, 2),
                         (actual, loads))
        for count in (0, 5):
            with self.assertRaises(ValueError):
                shards.partition(names, {}, count)

    def make_artifacts(self, root):
        directory = root / "artifacts"
        for index, name in enumerate(("a.Suite", "b.Suite"), 1):
            shard = directory / f"shard-{index}"
            shard.mkdir(parents=True)
            shards.write_inventory(shard / "full.txt", ["a.Suite", "b.Suite"])
            for kind in ("selected", "executed"):
                shards.write_inventory(shard / f"{kind}.txt", [name])
            (shard / "manifest.json").write_text(json.dumps({
                "target": "spark-3.5", "index": index, "count": 2, "revision": "head",
            }))
        return directory

    def test_gate_rejects_missing_duplicate_stale_or_unexecuted_suites(self):
        for mutation in ("none", "missing-artifact", "duplicate", "missing-suite", "stale", "different-full",
                         "not-executed", "empty", "duplicate-within"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                directory = self.make_artifacts(root)
                second = directory / "shard-2"
                if mutation == "missing-artifact":
                    second.rename(directory / "shard-3")
                elif mutation == "duplicate":
                    for kind in ("selected", "executed"):
                        shards.write_inventory(second / f"{kind}.txt", ["a.Suite"])
                elif mutation == "missing-suite":
                    for shard in directory.iterdir():
                        shards.write_inventory(shard / "full.txt", ["a.Suite", "b.Suite", "c.Suite"])
                elif mutation == "stale":
                    path = second / "manifest.json"
                    path.write_text(path.read_text().replace("head", "old"))
                elif mutation == "different-full":
                    shards.write_inventory(second / "full.txt", ["b.Suite"])
                elif mutation == "not-executed":
                    (second / "executed.txt").unlink()
                elif mutation == "empty":
                    (second / "executed.txt").write_text("")
                elif mutation == "duplicate-within":
                    shards.write_inventory(second / "executed.txt", ["b.Suite", "b.Suite"])
                output = root / "inventory.txt"
                if mutation == "none":
                    with redirect_stdout(io.StringIO()):
                        shards.aggregate(directory, "spark-3.5", 2, "head", output)
                    self.assertEqual(output.read_text(), "a.Suite\nb.Suite\n")
                else:
                    with self.assertRaises((ValueError, FileNotFoundError)):
                        shards.aggregate(directory, "spark-3.5", 2, "head", output)
                    self.assertFalse(output.exists())

    def test_actual_reports_must_match_selection_including_empty_tagged_suites(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = root / "target/test-shards/spark-3.5/shard-1"
            output.mkdir(parents=True)
            shards.write_inventory(output / "selected.txt", ["a.Suite"])
            reports = root / "ivm-extension/target/spark-3.5-antlr-4.9.3/test-reports"
            reports.mkdir(parents=True)
            report = reports / "TEST-a.Suite.xml"
            report.write_text('<testsuite name="a.Suite" tests="0" failures="0" errors="0"/>')
            shards.record(root, "spark-3.5", 1)
            self.assertEqual((output / "executed.txt").read_text(), "a.Suite\n")
            for xml in ('<testsuite name="a.Suite" failures="1"/>', '<testsuite name="extra.Suite"/>'):
                report.write_text(xml)
                with self.assertRaises(ValueError):
                    shards.record(root, "spark-3.5", 1)
            report.unlink()
            with self.assertRaises(ValueError):
                shards.record(root, "spark-3.5", 1)


if __name__ == "__main__":
    unittest.main()
