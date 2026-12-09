package org.openivm.spark.streaming

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.analyzer.SourceChangeLedger
import org.openivm.spark.common.{MvCatalog, StagingCatalog, StagingDelta}
import org.scalatest.funspec.AnyFunSpec

/** Materialized views over availableNow streaming tables observe every committed streaming append. */
class StreamingMaterializedViewCaptureSpec extends AnyFunSpec with StreamingSqlTestSupport {

  private def declaration(source: String, target: String): String =
    s"""CREATE STREAMING TABLE ${quoteIdentifier(target)}
       |OPTIONS ('trigger' = 'availableNow', 'outputMode' = 'append')
       |AS SELECT id, value FROM STREAM ${quoteIdentifier(source)}""".stripMargin

  private def assertMatches(view: String, stream: String): Unit = {
    val actual   = spark.table(view).select("value", "n")
    val expected = spark.sql(s"SELECT value, count(*) AS n FROM $stream GROUP BY value")
    withClue(s"actual=${actual.collect().mkString(",")} expected=${expected.collect().mkString(",")}") {
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  describe("a materialized view over an availableNow streaming table") {
    it("refreshes a consumed mixed-type DISTINCT projection from streaming appends") {
      val source = "capture_distinct_source"
      val stream = "capture_distinct_target"
      val view   = "mv_migration_source_assessment_arc_databases"
      createDeltaSource(source, "id INT, value STRING, amount DOUBLE, cost DECIMAL(18,2), observed TIMESTAMP")
      insertRows(source, "(1, 'one', 5.2, 1.15, TIMESTAMP '2026-01-02 00:00:00')")
      val declare = s"CREATE STREAMING TABLE $stream OPTIONS ('trigger' = 'availableNow', 'outputMode' = 'append') " +
        s"AS SELECT id, value, amount, cost, observed FROM STREAM $source"
      createStreamingSqlToCompletion(declare)
      val query = s"SELECT DISTINCT id, value, amount, cost, observed FROM $stream"
      spark.sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
      spark.sql(s"CREATE MATERIALIZED VIEW distinct_consumer AS SELECT * FROM $view").collect()
      val sources = MvCatalog.lookup(spark, TableIdentifier(view)).get.sourceTables
      insertRows(source, "(1, 'one', 5.2, 1.15, TIMESTAMP '2026-01-02 00:00:00'), (2, 'two', 8.0, 7.24, NULL)")
      createStreamingSqlToCompletion(declare).inputRows shouldBe 2L
      SourceChangeLedger.reconcile(spark, sources)
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      spark.sql("REFRESH MATERIALIZED VIEW distinct_consumer").collect()
      val expected = spark.sql(query)
      Seq(view, "distinct_consumer").foreach { name =>
        val actual = spark.table(name)
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      }
    }

    it("applies rows appended by later streaming runs as incremental inserts") {
      val source = "capture_stream_source"
      val stream = "capture_stream_target"
      val view   = "capture_stream_mv"
      createDeltaSource(source, "id INT, value STRING")
      insertRows(source, "(1, 'one'), (2, 'two')")
      createStreamingSqlToCompletion(declaration(source, stream))
      spark.sql(s"CREATE MATERIALIZED VIEW $view AS SELECT value, count(*) AS n FROM $stream GROUP BY value").collect()
      val sources = MvCatalog.lookup(spark, TableIdentifier(view)).get.sourceTables

      Seq("(3, 'one'), (4, 'three')", "(5, 'two'), (6, 'three'), (7, 'four')").foreach { rows =>
        insertRows(source, rows)
        createStreamingSqlToCompletion(declaration(source, stream)).inputRows should be > 0L
        SourceChangeLedger.reconcile(spark, sources)
        StagingCatalog.collectFor(spark, view, sources).map(_.opType).distinct shouldBe Seq(
          StagingDelta.OpTypes.Insert
        )
        spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
        assertMatches(view, stream)
      }
    }
  }
}
