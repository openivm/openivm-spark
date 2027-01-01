from unittest import TestCase

from openivm_spark_metrics import _render


def record(executor_id, *, tasks, duration, gc=0, read=0, write=0, input_bytes=0):
    return dict(id=executor_id, tasks=tasks, duration=duration, gc=gc, read=read,
                write=write, input=input_bytes, active=True)


def step(name, ms):
    return dict(view_name="sample_sales", refresh_id="refresh-27", profile_timestamp="2026-12-31",
                step_name=name, duration_ms=ms, detail="<private>")


class ReportTest(TestCase):
    def test_refresh_shows_ranked_phases_without_double_counting_nested_timings(self):
        # Main timings from the local sample; split the statement phase to exercise repeated steps.
        profile = [step(name, ms) for name, ms in (
            ("command_span", 5369), ("total_refresh", 5173), ("query_span", 5173),
            ("execute_refresh_sql_stmt", 2400), ("execute_refresh_sql_stmt", 1033),
            ("execute_refresh_sql_attempt", 3430), ("spark_sql", 3407),
            ("generate_refresh_sql.compile", 472), ("generate_refresh_sql.assembly", 59),
            ("metadata_pre_sql", 6), ("metadata_pre_sql", 29), ("metadata_pre_sql", 18),
            ("after_query_span", 162), ("acquire_locks", 21), ("state_backup", 1),
            ("rocksdb_operation", 24), ("rocksdb_operation", 16),
        )]
        workers = [
            record("0", tasks=43, duration=2500, read=16382, write=32765, input_bytes=4096),
            record("1", tasks=12, duration=500, read=2, write=3, input_bytes=2974),
        ]
        log = [dict(attempt_idx=0, stmt_order=1, category="merge", stmt_kind="MERGE", duration_ms=83,
                    sql_text="SELECT private_column")]
        page = _render(
            "Lab <Spark>", "app-27", "3.5.1", "spark://cluster", [], workers, profile, log,
            dict(materialized_view="other_view", duration_ms=97), "", "", [], 7900,
        )
        summary = page.split('<section class="ov-result">', 1)[1].split("</section>", 1)[0]
        self.assertIn("5.4 s total", summary)
        self.assertIn("3.4 s running refresh SQL, 472 ms compiling, 162 ms after the query", summary)
        self.assertIn("53 ms preparing metadata", summary)
        self.assertNotIn("acquiring locks", summary)
        self.assertEqual(summary.count('flex-grow:'), 6)
        self.assertIn(">64%</span>", summary)
        self.assertIn("including remaining phases and unprofiled time", summary)
        self.assertIn("Lab &lt;Spark&gt;", page)
        self.assertIn("Executor 0</span><span>2.5 s · 83.3%", page)
        self.assertIn("Executor 1</span><span>500 ms · 16.7%", page)
        self.assertIn("<dt>Read</dt><dd>16.4 KB</dd>", page)
        self.assertIn("<dt>Written</dt><dd>32.8 KB</dd>", page)
        self.assertIn("<dt>Read</dt><dd>7.1 KB</dd>", page)
        self.assertIn("<dt>Written</dt><dd>7.9 KB</dd>", page)
        self.assertIn("<dt>RocksDB operations</dt><dd>40 ms</dd>", page)
        self.assertIn("<dt>State backup</dt><dd>1 ms</dd>", page)
        self.assertIn("<td>merge</td><td>MERGE</td><td>83</td>", page)
        self.assertIn("<td>Elapsed (ms)</td><td>97</td>", page)
        self.assertNotIn("private", page)

    def test_spark_only_leaves_out_inapplicable_nodes_and_keeps_measured_zero(self):
        page = _render(
            "Local", "local-27", "4.1.0", "local[2]", [record("driver", tasks=0, duration=0)], [],
            [], [], None, "OpenIVM is not enabled.", "OpenIVM is not enabled.", [], 0,
        )
        self.assertIn("</svg>Driver</h3>", page)
        self.assertIn("<dt>Read</dt><dd>0 B</dd>", page)
        self.assertNotIn("</svg>Executors</h3>", page)
        self.assertNotIn("</svg>OpenIVM state store</h3>", page)
        self.assertNotIn("Unavailable", page)

    def test_partial_or_inconsistent_profile_never_claims_a_phase_breakdown(self):
        for profile in (
            [step("command_span", 40)] + [step("rocksdb_operation", 2)] * 100,
            [step("command_span", 20), step("execute_refresh_sql_stmt", 21)],
        ):
            with self.subTest(rows=len(profile)):
                page = _render("Local", "id", "4.1.0", "local[2]", [], [], profile, [], None, "", "", [])
                self.assertNotIn('<div class="ov-bar"', page)
