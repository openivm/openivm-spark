package org.openivm.spark.streaming

import org.apache.spark.sql.streaming.StreamingQueryException
import org.scalatest.funspec.AnyFunSpec

class StreamingSqlRawDeltaSpec extends AnyFunSpec with StreamingSqlTestSupport {
  private def raw(name: String, cdf: Boolean): Unit =
    spark
      .sql(
        s"""CREATE TABLE $name (id INT, value STRING) USING DELTA
         |TBLPROPERTIES ('delta.enableChangeDataFeed'='$cdf', 'delta.enableDeletionVectors'='false')""".stripMargin
      )
      .collect()

  private def mixedMerge(name: String): Unit =
    spark
      .sql(
        s"""MERGE INTO $name t USING (SELECT * FROM VALUES (1, 'updated'), (2, 'mixed-insert') AS src(id, value)) s
         |ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""".stripMargin
      )
      .collect()

  describe("raw Delta inputs to streaming tables") {
    Seq("log", "cdf").foreach { mode =>
      it(s"keeps append bags and skips entire mixed $mode commits across a rate-limited checkpoint") {
        val source = s"strraw_${mode}_src"
        val target = s"strraw_${mode}_out"
        raw(source, cdf = mode == "cdf")
        insertRows(source, "(1, 'before'), (1, 'before')")
        val declaration =
          s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow')
             |AS SELECT * FROM STREAM($source) WITH ('changeFeedMode'='$mode', 'skipChangeCommits'='true',
             |'startingVersion'='0', 'maxFilesPerTrigger'='1')""".stripMargin
        val first = createStreamingSqlToCompletion(declaration)
        mixedMerge(source)
        spark.sql(s"DELETE FROM $source WHERE id = 2").collect()
        val skipped = createStreamingSqlToCompletion(declaration)
        skipped.status.queryId shouldBe first.status.queryId
        assertBagEqual(target, "SELECT * FROM VALUES (1, 'before'), (1, 'before')")

        spark
          .sql(
            s"""MERGE INTO $source t USING (SELECT * FROM VALUES (3, 'insert-only') AS src(id, value)) s
             |ON t.id = s.id WHEN NOT MATCHED THEN INSERT *""".stripMargin
          )
          .collect()
        insertRows(source, "(4, 'DELETE')")
        insertRows(source, "(5, 'later')")
        val resumed = createStreamingSqlToCompletion(declaration)
        resumed.status.checkpointLocation shouldBe first.status.checkpointLocation
        resumed.progress.count(_.numInputRows > 0) should be >= 2
        spark.table(target).columns.toSeq shouldBe Seq("id", "value")
        assertBagEqual(
          target,
          "SELECT * FROM VALUES (1, 'before'), (1, 'before'), (3, 'insert-only'), (4, 'DELETE'), (5, 'later')"
        )
        val retuned =
          createStreamingSqlToCompletion(declaration.replace("'maxFilesPerTrigger'='1'", "'maxFilesPerTrigger'='3'"))
        retuned.status.queryId shouldBe first.status.queryId
        retuned.inputRows shouldBe 0L
        intercept[Exception](createStreamingSql(declaration.replace("'true'", "'false'"))).getMessage should include(
          "definition"
        )
      }

      it(s"fails an append-output $mode stream on a whole overwrite even when skip is enabled") {
        val source = s"strraw_${mode}_reset_src"
        val target = s"strraw_${mode}_reset_out"
        raw(source, cdf = mode == "cdf")
        insertRows(source, "(1, 'before')")
        val query = process(
          createStreamingSql(
            s"""CREATE STREAMING TABLE $target AS SELECT * FROM STREAM($source)
             |WITH ('changeFeedMode'='$mode', 'skipChangeCommits'='true')""".stripMargin
          )
        )
        spark.sql(s"INSERT OVERWRITE TABLE $source VALUES (2, 'replacement')").collect()
        val error = intercept[StreamingQueryException](process(query))
        error.getMessage.toLowerCase should include("overwrite")
        assertBagEqual(target, "SELECT 1, 'before'")
      }
    }

    it("keeps raw static lookup history over a view through active batches and restarts") {
      val events = "strraw_side_events"
      val labels = "strraw_side_labels"
      val view   = "strraw_side_view"
      val target = "strraw_side_out"
      raw(events, cdf = false)
      raw(labels, cdf = true)
      insertRows(labels, "(1, 'original')")
      spark.sql(s"CREATE VIEW $view AS SELECT id, upper(value) AS label FROM $labels").collect()
      insertRows(events, "(1, 'first')")
      val statement =
        s"""CREATE STREAMING TABLE $target AS SELECT e.value AS event, d.label, live.value AS live_label
           |FROM STREAM($events) WITH ('changeFeedMode'='log') AS e
           |JOIN $view WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='true') AS d ON e.id = d.id
           |JOIN $labels WITH ('changeFeedMode'='log') AS live ON e.id = live.id""".stripMargin
      val first = createStreamingSql(statement)
      val query = process(first)
      mixedMerge(labels)
      insertRows(labels, "(3, 'added')")
      insertRows(events, "(1, 'second'), (2, 'skipped'), (3, 'third')")
      process(query)
      spark.sql(s"UPDATE $labels SET value = 'rewritten' WHERE id = 3").collect()
      insertRows(events, "(3, 'kept')")
      process(query)
      stopStreamingSql(target)
      val check    = "spark.databricks.delta.retentionDurationCheck.enabled"
      val original = spark.conf.getOption(check)
      spark.conf.set(check, "false")
      try spark.sql(s"VACUUM $labels RETAIN 0 HOURS").collect()
      finally original.fold(spark.conf.unset(check))(value => spark.conf.set(check, value))
      insertRows(events, "(1, 'again'), (2, 'also skipped'), (3, 'persisted')")
      val resumed = createStreamingSql(statement.replace("'log') AS e", "'LOG', 'maxFilesPerTrigger'='1') AS e"))
      resumed.queryId shouldBe first.queryId
      process(resumed)
      assertBagEqual(
        target,
        """SELECT * FROM VALUES ('first', 'ORIGINAL', 'original'), ('second', 'ORIGINAL', 'updated'),
          |('third', 'ADDED', 'added'), ('kept', 'ADDED', 'rewritten'), ('again', 'ORIGINAL', 'updated'),
          |('persisted', 'ADDED', 'rewritten')""".stripMargin
      )
    }

    it("isolates repeated view leaves and a different provider on the same table") {
      val source = "strraw_view_src"
      val view   = "strraw_repeated_view"
      val target = "strraw_view_out"
      raw(source, cdf = true)
      insertRows(source, "(1, 'before')")
      mixedMerge(source)
      insertRows(source, "(3, 'later')")
      spark.sql(s"CREATE VIEW $view AS SELECT * FROM $source UNION ALL SELECT * FROM $source").collect()
      val statement =
        s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
           |SELECT * FROM STREAM($view) WITH ('changeFeedMode'='log', 'skipChangeCommits'='true', 'startingVersion'='0')
           |UNION ALL SELECT * FROM STREAM($source) WITH ('changeFeedMode'='cdf', 'startingVersion'='${sourceVersion(
            source
          )}')""".stripMargin
      createStreamingSqlToCompletion(statement)
      assertBagEqual(
        target,
        "SELECT * FROM VALUES (1, 'before'), (1, 'before'), (3, 'later'), (3, 'later'), (3, 'later')"
      )
    }

    it("rejects a non-append CDF correction by default instead of filtering its preimage") {
      val source = "strraw_strict_src"
      val target = "strraw_strict_out"
      raw(source, cdf = true)
      insertRows(source, "(1, 'original')")
      val query = process(
        createStreamingSql(
          s"CREATE STREAMING TABLE $target AS SELECT * FROM STREAM($source) WITH ('changeFeedMode'='cdf')"
        )
      )
      mixedMerge(source)
      intercept[StreamingQueryException](process(query)).getMessage.toLowerCase should include("correction")
      assertBagEqual(target, "SELECT 1, 'original'")
    }

    it("preserves event-time watermarks after hiding the CDF columns") {
      val source = "strraw_watermark_src"
      val target = "strraw_watermark_out"
      spark
        .sql(s"""CREATE TABLE $source (id INT, ts TIMESTAMP) USING DELTA
                    |TBLPROPERTIES ('delta.enableChangeDataFeed'='true')""".stripMargin)
        .collect()
      insertRows(source, "(1, TIMESTAMP '2024-01-01 00:01:00'), (2, TIMESTAMP '2024-01-01 01:00:00')")
      createStreamingSqlToCompletion(
        s"""CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow') AS
           |SELECT window(e.ts, '10 minutes').start AS bucket, COUNT(*) AS n
           |FROM STREAM($source) WITH ('changeFeedMode'='cdf')
           |WATERMARK e.ts DELAY OF INTERVAL 1 MINUTE AS e GROUP BY window(e.ts, '10 minutes')""".stripMargin
      )
      assertBagEqual(target, "SELECT TIMESTAMP '2024-01-01 00:00:00', CAST(1 AS BIGINT)")
    }

    it("does not reuse a stream checkpoint for a replacement table at the same name") {
      val source = "strraw_replaced_src"
      val target = "strraw_replaced_out"
      raw(source, cdf = false)
      insertRows(source, "(1, 'original')")
      val statement =
        s"""CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow') AS
           |SELECT * FROM STREAM($source) WITH ('changeFeedMode'='log')""".stripMargin
      createStreamingSqlToCompletion(statement)
      spark.sql(s"DROP TABLE $source").collect()
      raw(source, cdf = false)
      insertRows(source, "(1, 'replacement')")
      intercept[Exception](createStreamingSql(statement)).getMessage.toLowerCase should include("definition")
      assertBagEqual(target, "SELECT 1, 'original'")
    }

    it("rejects invalid policies, unavailable CDF and aliases of managed targets before starting a writer") {
      val source  = "strraw_validation_src"
      val managed = "strraw_validation_managed"
      val alias   = "strraw_validation_alias"
      val target  = "strraw_validation_out"
      raw(source, cdf = false)
      insertRows(source, "(1, 'test')")
      createStreamingSqlToCompletion(
        s"CREATE STREAMING TABLE $managed OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM($source)"
      )
      spark.sql(s"CREATE VIEW $alias AS SELECT * FROM $managed").collect()
      Seq(
        s"STREAM($source) WITH ('changeFeedMode'='other')",
        s"STREAM($source) WITH ('changeFeedMode'='log', 'skipChangeCommits'='yes')",
        s"STREAM($source) WITH ('changeFeedMode'='log', 'ignoreChanges'='true')",
        s"STREAM($source) WITH ('changeFeedMode'='cdf')",
        s"STREAM($alias) WITH ('changeFeedMode'='log')"
      ).foreach { input =>
        intercept[Exception](createStreamingSql(s"CREATE STREAMING TABLE $target AS SELECT * FROM $input"))
        spark.catalog.tableExists(target) shouldBe false
      }
      val error = intercept[Exception](
        createStreamingSql(
          s"""CREATE STREAMING TABLE $target AS SELECT e.id FROM STREAM($source) e
           |JOIN $alias WITH ('changeFeedMode'='log') d ON e.id=d.id""".stripMargin
        )
      )
      error.getMessage should include("managed")
      spark.catalog.tableExists(target) shouldBe false
    }
  }
}
