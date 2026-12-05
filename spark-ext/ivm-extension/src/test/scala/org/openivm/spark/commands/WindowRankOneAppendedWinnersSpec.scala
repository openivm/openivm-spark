package org.openivm.spark.commands

import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class WindowRankOneAppendedWinnersSpec extends AnyFunSpec with Matchers {
  private def withSpark(body: SparkSession => Unit): Unit = {
    val warehouse = new File(s"target/test-warehouse-rank-one-append-${UUID.randomUUID().toString.take(8)}")
    warehouse.mkdirs()
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("WindowRankOneAppendedWinnersSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    try body(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def rows(spark: SparkSession, sql: String): Set[Row] = spark.sql(sql).collect().toSet

  it("maintains a two-key rank-one view from appended rows only") {
    withSpark { spark =>
      val suffix = UUID.randomUUID().toString.replace("-", "").take(8)
      val src    = s"rank_src_$suffix"
      val target = s"rank_target_$suffix"
      val query =
        s"""SELECT ts, a, b, units FROM (
           |  SELECT ts, a, COALESCE(b, 'none') AS b, units,
           |         ROW_NUMBER() OVER (PARTITION BY a, COALESCE(b, 'none') ORDER BY ts DESC, units DESC NULLS LAST) AS rn
           |  FROM $src WHERE units IS NULL OR units >= 0
           |) ranked WHERE rn = 1""".stripMargin
      // A COALESCE output is not a partition attribute, so key the window on stored columns only.
      val keyedQuery =
        s"""SELECT ts, a, b, units FROM (
           |  SELECT ts, a, b, units,
           |         ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY ts DESC, units DESC NULLS LAST) AS rn
           |  FROM (SELECT ts, a, COALESCE(b, 'none') AS b, units FROM $src WHERE units IS NULL OR units >= 0) s
           |) ranked WHERE rn = 1""".stripMargin
      spark.sql(s"CREATE TABLE $src (ts INT, a STRING, b STRING, units INT) USING DELTA")
      spark.sql(s"""INSERT INTO $src VALUES
                   |  (10, 'x', 'p', 1), (20, 'x', 'p', 2), (5, 'x', 'q', 1),
                   |  (7, 'y', NULL, 3), (8, NULL, 'p', 1), (3, 'z', 'p', -1)""".stripMargin)
      spark.sql(s"CREATE TABLE $target USING DELTA AS $keyedQuery")

      // Appended batch: a new winner for (x, p), a loser for (x, q), a new key (w, p),
      // a new winner for the NULL key, a NULL b that maps onto (y, none), and a filtered row.
      val appendedSql =
        """SELECT * FROM VALUES
          |  (30, 'x', 'p', 1), (1, 'x', 'q', 9), (4, 'w', 'p', 2),
          |  (9, CAST(NULL AS STRING), 'p', 0), (11, 'y', CAST(NULL AS STRING), 1), (99, 'z', 'p', -5)
          |AS t(ts, a, b, units)""".stripMargin
      spark.sql(s"INSERT INTO $src $appendedSql")
      val appended = spark.sql(appendedSql)

      WindowRankOne.recognize(spark, query) shouldBe None // COALESCE key is not a stored attribute
      val shape = WindowRankOne.recognize(spark, keyedQuery).get
      shape.keys shouldBe Seq("a", "b")
      val schema = spark.table(target).schema
      WindowRankOne.mergeableSchema(schema, shape) shouldBe true

      val deltaRows = WindowRankOne.appendedWinners(spark, keyedQuery, shape, appended).get
      deltaRows.createOrReplaceTempView("delta_winners")
      spark.sql(
        s"CREATE OR REPLACE TEMPORARY VIEW stored_winners AS SELECT t.* FROM $target t " +
          "WHERE EXISTS (SELECT 1 FROM delta_winners d WHERE t.`a` <=> d.`a` AND t.`b` <=> d.`b`)"
      )
      val columns = schema.fieldNames.toSeq
      val best    = WindowRankOne.bestCandidatesSql(shape, columns, "stored_winners", "delta_winners", "`is_stored`")
      spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW best_winners AS $best")
      rows(spark, "SELECT a, b FROM best_winners GROUP BY a, b HAVING count(*) > 1") shouldBe empty
      spark.sql(
        "CREATE OR REPLACE TEMPORARY VIEW changed_winners AS SELECT ts, a, b, units FROM best_winners WHERE NOT `is_stored`"
      )
      rows(spark, "SELECT a, b FROM changed_winners") shouldBe Set(
        Row("x", "p"),
        Row("w", "p"),
        Row(null, "p"),
        Row("y", "none")
      )
      spark.sql(WindowRankOne.appendMergeSql(target, columns, shape, "changed_winners"))

      rows(spark, s"SELECT * FROM $target") shouldBe rows(spark, keyedQuery)
    }
  }

  it("rejects shapes whose window input is not row-local over one source") {
    withSpark { spark =>
      val suffix = UUID.randomUUID().toString.replace("-", "").take(8)
      val src    = s"rank_reject_src_$suffix"
      val dim    = s"rank_reject_dim_$suffix"
      spark.sql(s"CREATE TABLE $src (ts INT, a STRING, units INT) USING DELTA")
      spark.sql(s"CREATE TABLE $dim (a STRING) USING DELTA")
      val appended = spark.sql("SELECT * FROM VALUES (1, 'x', 1) AS t(ts, a, units)")
      val joined =
        s"""SELECT ts, a FROM (
           |  SELECT s.ts, s.a, ROW_NUMBER() OVER (PARTITION BY s.a ORDER BY s.ts DESC) AS rn
           |  FROM $src s JOIN $dim d ON s.a = d.a
           |) r WHERE rn = 1""".stripMargin
      val antiJoined =
        s"""SELECT ts, a FROM (
           |  SELECT ts, a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts DESC) AS rn FROM $src
           |) r WHERE rn = 1 AND NOT EXISTS (SELECT 1 FROM $dim d WHERE d.a = r.a)""".stripMargin
      Seq(joined, antiJoined).foreach { query =>
        WindowRankOne
          .recognize(spark, query)
          .flatMap(WindowRankOne.appendedWinners(spark, query, _, appended)) shouldBe None
      }
    }
  }
}
