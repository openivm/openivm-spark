from unittest import TestCase

from openivm_spark_metrics import _render


class ReportTest(TestCase):
    def test_recorded_refresh_labels_keep_counters_with_their_source(self):
        driver = dict(tasks=19, duration=273, gc=9, read=2, write=3, input=1, active=True)
        executor = dict(tasks=401, duration=793, gc=26, read=16382, write=32765, input=4095, active=True)
        profile = [
            dict(view_name="sample_sales", refresh_id="refresh-27", profile_timestamp="2026-12-31",
                 step_name=step, duration_ms=duration, detail="<private>")
            for step, duration in (("rocksdb_operation", 11), ("rocksdb_operation", 29), ("state_backup", 76))
        ]
        statements = [dict(attempt_idx=0, stmt_order=1, category="merge", stmt_kind="MERGE", duration_ms=83,
                           sql_text="SELECT private_column")]
        page = _render(
            "Lab <Spark>", "app-27", "3.5.1", "spark://cluster", [driver], [executor], profile, statements,
            dict(materialized_view="other_view", duration_ms=97), "", "", [],
        )
        self.assertIn("Lab &lt;Spark&gt;", page)
        self.assertIn("<dt>Tasks</dt><dd>401</dd>", page)
        self.assertIn("<dt>Read</dt><dd>16,384 B</dd>", page)
        self.assertIn("<dt>Write</dt><dd>32,768 B</dd>", page)
        self.assertIn("<dt>Observed Spark input (all sources)</dt><dd>4,096 B</dd>", page)
        self.assertIn("<dt>RocksDB operations</dt><dd>40 ms</dd>", page)
        self.assertIn("<dt>State backup</dt><dd>76 ms</dd>", page)
        self.assertIn("refresh-27", page)
        self.assertIn("<td>merge</td><td>MERGE</td><td>83</td>", page)
        self.assertIn("<td>Elapsed (ms)</td><td>97</td>", page)
        self.assertNotIn("private", page)

    def test_spark_only_distinguishes_measured_zero_from_missing_openivm(self):
        driver = dict(tasks=0, duration=0, gc=0, read=0, write=0, input=0, active=True)
        page = _render(
            "Local", "local-27", "4.1.0", "local[2]", [driver], [], [], [], None,
            "OpenIVM is not enabled.", "OpenIVM is not enabled.", [],
        )
        self.assertIn("Local tasks run on the driver.", page)
        self.assertIn("<dt>Read</dt><dd>0 B</dd>", page)
        self.assertIn("<dt>State backup</dt><dd>Unavailable</dd>", page)
        self.assertIn("OpenIVM is not enabled.", page)

    def test_capped_profile_does_not_present_partial_operation_totals(self):
        row = dict(view_name="sample_sales", refresh_id="refresh-27", profile_timestamp="2026-12-31",
                   step_name="rocksdb_operation", duration_ms=2)
        page = _render("App", "app-27", "4.1.0", "local[2]", [], [], [row] * 101, [], None, "", "", [])
        self.assertIn("Showing the first 100 rows.", page)
        self.assertIn("<dt>RocksDB operations</dt><dd>Unavailable</dd>", page)
