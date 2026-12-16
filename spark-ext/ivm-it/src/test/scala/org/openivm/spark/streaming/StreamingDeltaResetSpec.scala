package org.openivm.spark.streaming

import org.scalatest.funspec.AnyFunSpec

class StreamingDeltaResetSpec extends AnyFunSpec with StreamingSqlTestSupport {
  private val options = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"

  private def raw(name: String): Unit =
    spark
      .sql(s"""CREATE TABLE $name (id INT, value STRING) USING DELTA
                 |TBLPROPERTIES ('delta.enableDeletionVectors'='false')""".stripMargin)
      .collect()

  private def statement(target: String, query: String): String =
    s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS $query"

  describe("AvailableNow raw Delta resets") {
    it("replaces a filtered view at the proved version, then appends only its accepted suffix") {
      val source = "strreset_view_src"
      val view   = "strreset_filtered"
      val target = "strreset_view_out"
      val child  = "strreset_view_child"
      raw(source)
      insertRows(source, "(1, 'old')")
      spark.sql(s"CREATE VIEW $view AS SELECT id, upper(value) AS label FROM $source WHERE id > 0").collect()
      val sql        = statement(target, s"SELECT * FROM STREAM($view) $options")
      val first      = createStreamingSqlToCompletion(sql)
      val generation = StreamingTableMetadata.readOwnedManifest(spark, Seq(target)).target.tableId
      createStreamingSqlToCompletion(statement(child, s"SELECT * FROM STREAM($target)"))
      insertRows(source, "(9, 'before')")
      spark.sql(s"INSERT OVERWRITE TABLE $source VALUES (2, 'reset'), (2, 'reset'), (-1, 'excluded')").collect()
      spark.sql(s"UPDATE $source SET value = 'skipped' WHERE id = 2").collect()
      insertRows(source, "(3, 'after')")
      val reset = createStreamingSqlToCompletion(sql)
      reset.status.queryId shouldBe first.status.queryId
      reset.status.checkpointLocation shouldBe first.status.checkpointLocation
      StreamingTableMetadata.readOwnedManifest(spark, Seq(target)).target.tableId shouldBe generation
      assertBagEqual(target, "SELECT * FROM VALUES (2, 'RESET'), (2, 'RESET'), (3, 'AFTER')")
      assertBagEqual(child, "SELECT 1, 'OLD'")
      val version = sourceVersion(target)
      createStreamingSqlToCompletion(sql).inputRows shouldBe 0L
      sourceVersion(target) shouldBe version

      spark.sql(s"INSERT OVERWRITE TABLE $source SELECT 1, 'empty' WHERE false").collect()
      createStreamingSqlToCompletion(sql).status.queryId shouldBe first.status.queryId
      assertBagEqual(target, s"SELECT * FROM $view")
      insertRows(source, "(4, 'later')")
      createStreamingSqlToCompletion(sql)
      assertBagEqual(target, "SELECT 4, 'LATER'")
    }

    it("does not authorize a replacement from a predicate-scoped overwrite") {
      val source = "strreset_partial_src"
      val target = "strreset_partial_out"
      raw(source)
      insertRows(source, "(1, 'old'), (2, 'unchanged')")
      val sql = statement(target, s"SELECT * FROM STREAM($source) $options")
      createStreamingSqlToCompletion(sql)
      val path = spark.sql(s"DESCRIBE DETAIL $source").select("location").head().getString(0)
      spark
        .sql("SELECT 1 AS id, 'replacement' AS value")
        .write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", "id = 1")
        .save(path)
      insertRows(source, "(3, 'after')")
      createStreamingSqlToCompletion(sql)
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'old'), (2, 'unchanged'), (3, 'after')")
    }

    it("resets a retained static lookup without rewriting unrelated event history") {
      val events = "strreset_side_events"
      val labels = "strreset_side_labels"
      val target = "strreset_side_out"
      raw(events)
      raw(labels)
      insertRows(labels, "(1, 'initial')")
      insertRows(events, "(1, 'first')")
      val sql = statement(
        target,
        s"""SELECT e.value AS event, d.label FROM STREAM($events) WITH ('changeFeedMode'='log') e
           |LEFT JOIN (SELECT id, MAX(value) AS label FROM $labels $options GROUP BY id) d ON e.id=d.id""".stripMargin
      )
      val first = createStreamingSqlToCompletion(sql)
      insertRows(labels, "(4, 'before')")
      spark.sql(s"INSERT OVERWRITE TABLE $labels VALUES (2, 'reset')").collect()
      spark.sql(s"UPDATE $labels SET value = 'ignored' WHERE id = 2").collect()
      insertRows(labels, "(3, 'after')")
      insertRows(events, "(1, 'missing'), (2, 'seen'), (3, 'tail'), (4, 'old append')")
      createStreamingSqlToCompletion(sql).status.queryId shouldBe first.status.queryId
      assertBagEqual(
        target,
        """SELECT * FROM VALUES ('first', 'initial'), ('missing', NULL), ('seen', 'reset'),
          |('tail', 'after'), ('old append', NULL)""".stripMargin
      )
    }

    it("rejects an overwrite rather than discarding another UNION driver's history") {
      val left   = "strreset_multi_left"
      val right  = "strreset_multi_right"
      val target = "strreset_multi_out"
      raw(left)
      raw(right)
      insertRows(left, "(1, 'left')")
      insertRows(right, "(2, 'right')")
      val sql =
        statement(target, s"SELECT * FROM STREAM($left) $options UNION ALL SELECT * FROM STREAM($right) $options")
      createStreamingSqlToCompletion(sql)
      spark.sql(s"INSERT OVERWRITE TABLE $left VALUES (3, 'replacement')").collect()
      intercept[Exception](createStreamingSqlToCompletion(sql)).getMessage.toLowerCase should include("overwrite")
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'left'), (2, 'right')")
    }
  }
}
