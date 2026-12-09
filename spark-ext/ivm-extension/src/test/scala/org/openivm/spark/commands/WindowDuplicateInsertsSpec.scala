package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, lit}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class WindowDuplicateInsertsSpec extends AnyFunSpec with Matchers {
  private def withSpark(body: SparkSession => Unit): Unit = {
    val warehouse = new File(s"target/test-warehouse-duplicate-inserts-${UUID.randomUUID().toString.take(8)}")
    warehouse.mkdirs()
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("WindowDuplicateInsertsSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .getOrCreate()
    try body(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def multiset(df: DataFrame): Map[Row, Int] =
    df.collect().toSeq.groupBy(identity).map { case (row, rows) => row -> rows.size }

  /** Rank-one dedupe, a GROUP BY and a global ROW_NUMBER, like a monthly snapshot. */
  private def snapshotQuery(tx: String): String =
    s"""WITH latest AS (
       |  SELECT t, hh, path, u, d,
       |         ROW_NUMBER() OVER (PARTITION BY path, d ORDER BY t DESC) AS rn
       |  FROM (SELECT t, hh, path, u, CAST(t / 10 AS INT) AS d FROM $tx) WHERE t >= 0
       |), deduped AS (SELECT t, hh, path, u, d FROM latest WHERE rn = 1),
       |agg AS (
       |  SELECT d, hh, COUNT(DISTINCT path) AS n, SUM(u) AS s FROM deduped GROUP BY d, hh
       |)
       |SELECT ROW_NUMBER() OVER (ORDER BY d NULLS FIRST, hh NULLS FIRST) AS pk, d, hh, n, s
       |FROM agg WHERE n > 0""".stripMargin

  /** Rank-one over a UNION ALL of joins, like a point-in-time active view. */
  private def joinedQuery(ev: String, ei: String): String =
    s"""SELECT lis.k, lis.a, ei.mode FROM (
       |  SELECT k, a FROM (
       |    SELECT csr.k, csr.a, ROW_NUMBER() OVER (PARTITION BY csr.k ORDER BY csr.t DESC, csr.a DESC) AS rn
       |    FROM (
       |      SELECT e.path AS k, e.t, e.hh AS a FROM $ev e INNER JOIN $ei i ON e.path = i.k WHERE i.mode = 'observed'
       |      UNION ALL
       |      SELECT e.path AS k, e.t, e.hh AS a FROM $ev e INNER JOIN $ei i ON e.path = i.k WHERE i.mode = 'reported'
       |    ) csr
       |  ) x WHERE x.rn = 1
       |) lis INNER JOIN $ei ei ON lis.k = ei.k""".stripMargin

  private def create(spark: SparkSession): (String, String) = {
    val s  = UUID.randomUUID().toString.replace("-", "").take(8)
    val tx = s"tx_$s"
    val ei = s"ei_$s"
    spark.sql(s"CREATE TABLE $tx (path STRING, t INT, hh INT, u DOUBLE, note STRING) USING DELTA")
    spark.sql(s"""INSERT INTO $tx VALUES
                 |  ('a', 1, 1, 1.5, 'x'), ('a', 3, 1, 2.0, 'x'), ('a', 12, 2, 0.0, 'x'),
                 |  ('b', 5, 1, CAST('NaN' AS DOUBLE), 'x'), ('b', 15, NULL, -0.0, 'x'),
                 |  (NULL, 7, 2, 4.0, 'x'), ('c', -1, 3, 9.0, 'x')""".stripMargin)
    spark.sql(s"CREATE TABLE $ei (k STRING, mode STRING) USING DELTA")
    spark.sql(s"INSERT INTO $ei VALUES ('a', 'observed'), ('b', 'reported'), ('c', 'observed')")
    (tx, ei)
  }

  /** Inserts rows, registers them as the signed delta and checks the proof against a recompute. */
  private def insertAndCheck(
      spark: SparkSession,
      tx: String,
      query: String,
      rowsSql: String
  ): WindowDuplicateInserts.Check = {
    val before = multiset(spark.sql(query))
    // Materialize the rows first: a view over the table would also see them after the append.
    val schema   = spark.table(tx).schema
    val rows     = spark.sql(rowsSql).select(schema.fields.toSeq.map(f => col(f.name).cast(f.dataType)): _*)
    val inserted = spark.createDataFrame(spark.sparkContext.parallelize(rows.collect().toSeq), schema)
    inserted.withColumn("openivm_multiplicity", lit(1)).createOrReplaceTempView(s"openivm_delta_$tx")
    inserted.write.format("delta").mode("append").saveAsTable(tx)
    val arms = WindowDuplicateInserts.plan(spark, query, Seq(tx), Seq(tx)).fold(r => fail(r), identity)
    val check =
      WindowDuplicateInserts.check(
        spark,
        spark.table(tx),
        s"openivm_delta_$tx",
        arms.head.columns,
        "openivm_multiplicity"
      )
    if (check.proven) multiset(spark.sql(query)) shouldBe before
    check
  }

  describe("WindowDuplicateInserts.plan") {
    it("reads only the columns the query uses through a rank-one dedupe") {
      withSpark { spark =>
        val (tx, ei) = create(spark)
        WindowDuplicateInserts.plan(spark, snapshotQuery(tx), Seq(tx), Seq(tx)) match {
          case Right(Seq(arm)) => arm.columns.map(_.toLowerCase).toSet shouldBe Set("t", "hh", "path", "u")
          case other           => fail(other.toString)
        }
        WindowDuplicateInserts.plan(spark, joinedQuery(tx, ei), Seq(tx, ei), Seq(tx)).isRight shouldBe true
        WindowDuplicateInserts
          .plan(spark, s"SELECT DISTINCT path FROM $tx", Seq(tx), Seq(tx))
          .isRight shouldBe true
        WindowDuplicateInserts
          .plan(spark, s"SELECT path, MAX(t) AS t, COUNT(DISTINCT hh) AS n FROM $tx GROUP BY path", Seq(tx), Seq(tx))
          .isRight shouldBe true
      }
    }

    it("rejects paths where repeated rows change the result") {
      withSpark { spark =>
        val (tx, ei) = create(spark)
        def reason(query: String, changed: Seq[String] = Seq(tx)): String =
          WindowDuplicateInserts.plan(spark, query, Seq(tx, ei), changed).swap.getOrElse("accepted")
        reason(s"SELECT path, SUM(u) AS s FROM $tx GROUP BY path") shouldBe "operator:Aggregate"
        reason(s"SELECT path, t FROM $tx") shouldBe "no_dedupe"
        reason(
          s"SELECT path FROM (SELECT path, RANK() OVER (PARTITION BY path ORDER BY t) AS r FROM $tx) WHERE r = 1"
        ) shouldBe "window_not_rank_one"
        reason(
          s"SELECT path FROM (SELECT path, ROW_NUMBER() OVER (PARTITION BY path ORDER BY t) AS r FROM $tx) WHERE r <= 2"
        ) shouldBe "window_not_rank_one"
        reason(
          s"SELECT path, r FROM (SELECT path, ROW_NUMBER() OVER (PARTITION BY path ORDER BY t) AS r FROM $tx)"
        ) shouldBe "window_not_rank_one"
        reason(
          s"SELECT path FROM (SELECT path, ROW_NUMBER() OVER (ORDER BY t) AS r FROM $tx) " +
            "WHERE CAST(r AS BOOLEAN) = CAST(1 AS BOOLEAN)"
        ) shouldBe "window_not_rank_one"
        reason(s"SELECT DISTINCT path FROM $tx WHERE rand() < 2") shouldBe "nondeterministic"
        // The lookup is read without a dedupe above it.
        reason(joinedQuery(tx, ei), Seq(ei)) shouldBe "no_dedupe"
      }
    }
  }

  describe("WindowDuplicateInserts.check") {
    it("proves copies of held rows, including NaN, signed zero and unread columns, leave the result unchanged") {
      withSpark { spark =>
        val (tx, _) = create(spark)
        val check = insertAndCheck(
          spark,
          tx,
          snapshotQuery(tx),
          s"SELECT path, t, hh, u, 'copy' AS note FROM $tx WHERE t IN (3, 5, 15) " +
            s"UNION ALL SELECT path, t, hh, u, note FROM $tx WHERE t = 3"
        )
        check.proven shouldBe true
        check.insertedRows shouldBe 3L
      }
    }

    it("rejects new rows, repeated new rows and a different signed zero") {
      withSpark { spark =>
        val (tx, ei) = create(spark)
        insertAndCheck(
          spark,
          tx,
          snapshotQuery(tx),
          "SELECT 'a' AS path, 20 AS t, 1 AS hh, 1.0 AS u, 'n' AS note"
        ).reason shouldBe "new_rows"
        insertAndCheck(
          spark,
          tx,
          snapshotQuery(tx),
          "SELECT 'q' AS path, 2 AS t, 1 AS hh, 1.0 AS u, 'n' AS note UNION ALL SELECT 'q', 2, 1, 1.0, 'n'"
        ).proven shouldBe false
        insertAndCheck(
          spark,
          tx,
          snapshotQuery(tx),
          "SELECT 'a' AS path, 12 AS t, 2 AS hh, CAST('-0.0' AS DOUBLE) AS u, 'x' AS note"
        ).proven shouldBe false
        insertAndCheck(spark, tx, joinedQuery(tx, ei), s"SELECT * FROM $tx WHERE path = 'a'").proven shouldBe true
      }
    }

    it("rejects a signed batch containing a retraction") {
      withSpark { spark =>
        val (tx, _) = create(spark)
        val held    = spark.table(tx)
        held
          .where("t = 3")
          .withColumn("sign", lit(1))
          .union(held.where("t = 5").withColumn("sign", lit(-1)))
          .createOrReplaceTempView("signed_batch")
        WindowDuplicateInserts.check(spark, held, "signed_batch", Seq("path", "t"), "sign").reason shouldBe
          "mutating_delta"
      }
    }
  }
}
