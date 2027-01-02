package org.openivm.spark.commands

import org.apache.spark.sql.sources.DataSourceRegister
import org.openivm.spark.common.{FeatureGate, OwnTableReads}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicInteger
import scala.util.Try

/** Made each time Spark looks a format's name up, as every registered data source is. */
class CountedSource extends DataSourceRegister {
  CountedSource.lookups.incrementAndGet()
  override def shortName(): String = "openivm_counted"
}

object CountedSource {
  val lookups = new AtomicInteger()
}

class OwnTableReadsSpec extends IvmParitySpecBase("own-table-reads") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect" -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false"
  )

  private def lookups(body: => Unit): Int = {
    val before = CountedSource.lookups.get
    body
    CountedSource.lookups.get - before
  }

  it("reads a table as spark.read does, without looking its format's name up") {
    sql(
      "CREATE TABLE otr_rows (id INT, part STRING) USING DELTA PARTITIONED BY (part) TBLPROPERTIES " +
        "('delta.columnMapping.mode' = 'name', 'delta.enableDeletionVectors' = 'true')"
    )
    sql("INSERT INTO otr_rows VALUES (1, 'a'), (1, 'a'), (2, 'b'), (3, NULL)")
    sql("DELETE FROM otr_rows WHERE id = 2")
    val path = new java.io.File(warehouseDir, "otr_rows").toString
    lookups(spark.read.format("delta").load(path)) should be > 0
    Seq(Map.empty[String, String], Map("versionAsOf" -> "1")).foreach { options =>
      val expected = spark.read.format("delta").options(options).load(path)
      lookups(OwnTableReads.load(spark, path, options.toSeq: _*)) shouldBe 0
      val read = OwnTableReads.load(spark, path, options.toSeq: _*)
      read.schema shouldBe expected.schema
      read.queryExecution.analyzed.sameResult(expected.queryExecution.analyzed) shouldBe true
      read.exceptAll(expected).count() shouldBe 0
      expected.exceptAll(read).count() shouldBe 0
    }
  }

  it("fails as spark.read does where a path has no table or no such version") {
    sql("CREATE TABLE otr_one (id INT) USING DELTA")
    val path = new java.io.File(warehouseDir, "otr_one").toString
    Seq(path + "_none" -> Map.empty[String, String], path -> Map("versionAsOf" -> "7")).foreach { case (at, options) =>
      def failure(read: => Any) = Try(read).failed.map(e => e.getClass.getName -> e.getMessage).get
      failure(OwnTableReads.load(spark, at, options.toSeq: _*)) shouldBe
        failure(spark.read.format("delta").options(options).load(at))
    }
  }

  it("looks no format's name up to read a published view's rows before it changes them") {
    sql("CREATE TABLE otr_facts (g INT, v INT) USING DELTA")
    sql("INSERT INTO otr_facts VALUES (1, 10), (1, 20), (2, 5)")
    val query = "SELECT g, v, RANK() OVER (PARTITION BY g ORDER BY v DESC, g) AS r FROM otr_facts"
    sql(
      "CREATE MATERIALIZED VIEW otr_ranked TBLPROPERTIES ('openivm.publish.table' = 'otr_public') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
    sql("INSERT INTO otr_facts VALUES (1, 30)")
    lookups { sql("REFRESH MATERIALIZED VIEW otr_ranked").collect(); () } shouldBe 0
    assertMvCorrect("otr_public", query)
  }
}
