package org.openivm.spark.commands

import java.nio.file.{Files, Path, Paths}

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object CreateOrRefreshStop {
  val source = "default.cor23_source"
  val parent = "default.cor23_parent"
  val child  = "default.cor23_child"
  val query  = s"SELECT k, COUNT(*) AS n FROM $source GROUP BY k"
  val reader = s"SELECT k,n FROM $parent"
  def ddl(full: Boolean, body: String = query): String =
    s"CREATE OR REFRESH MATERIALIZED VIEW $parent TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}') " +
      s"REFRESH POLICY INCREMENTAL STRICT ${if (full) "FULL " else ""}AS $body"

  def generation(spark: SparkSession, view: String): (String, Long) = {
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val head = DeltaTableVersion.requireSnapshot(spark, MvCatalog.lookup(spark, id).get.location)
    head.metadata.id -> head.version
  }

  def setup(spark: SparkSession): Unit = {
    spark.sql(s"CREATE TABLE $source(k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (1),(1),(2)")
    spark.sql(ddl(full = false))
    spark.sql(s"CREATE MATERIALIZED VIEW $child AS $reader")
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = RetypeStopRestart.start(root, 0)
    setup(spark)
    Files.write(
      root.resolve("ids"),
      Seq(generation(spark, parent)._1, generation(spark, child)._1, generation(spark, parent)._2.toString)
        .mkString("\n")
        .getBytes("UTF-8")
    )
    spark.sql(s"INSERT INTO $source VALUES (1),(3)")
    val stop = () => Runtime.getRuntime.halt(73)
    if (args(1) == "before")
      CommandConcurrencyInjection.withBeforeRefreshCapture(stop())(spark.sql(ddl(full = true)).collect())
    else CommandConcurrencyInjection.withBeforeRefreshPublication(stop())(spark.sql(ddl(full = true)).collect())
  }
}

class CreateOrRefreshCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  import CreateOrRefreshStop._

  private def inDriver(root: Path, epoch: Int)(check: SparkSession => Unit): Unit = {
    val spark = RetypeStopRestart.start(root, epoch)
    try check(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def exact(spark: SparkSession): Unit = {
    val expected = spark.sql(query)
    Seq(parent, child).foreach { view =>
      val actual = spark.table(view)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("forces a full rebuild despite an unchanged hash and refuses a different body or plain target") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "cor23-")
    inDriver(root, 0) { spark =>
      setup(spark)
      val (id, v) = generation(spark, parent)
      spark.sql(ddl(full = true))
      generation(spark, parent) shouldBe (id -> (v + 1))
      val changed = ddl(full = true, body = query.replace("COUNT(*)", "COUNT(*)+1"))
      intercept[IllegalStateException](spark.sql(changed)).getMessage should include("definition")
      generation(spark, parent) shouldBe (id -> (v + 1))
      intercept[IllegalStateException](spark.sql(ddl(full = true).replace(parent, source))).getMessage should include(
        "unowned"
      )
      spark.sql(s"INSERT INTO $source VALUES (3),(3)")
      spark.sql(ddl(full = false))
      spark.sql(s"REFRESH MATERIALIZED VIEW $child")
      exact(spark)
      val state = generation(spark, parent)
      spark.sql(s"DROP TABLE $source")
      spark.sql(s"CREATE TABLE $source(k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      intercept[IllegalStateException](spark.sql(ddl(full = true))).getMessage should include("definition")
      generation(spark, parent) shouldBe state
    }
  }

  Seq("before", "after").foreach { point =>
    it(s"recovers the same parent and reader in a cold driver after stopping $point the target commit") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "cor23-")
      stopDriver(root, "org.openivm.spark.commands.CreateOrRefreshStop", point)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val ids = Files.readAllLines(root.resolve("ids"))
      inDriver(root, 1) { spark =>
        generation(spark, parent) shouldBe (ids.get(0) -> (ids.get(2).toLong + (if (point == "after") 1L else 0L)))
        spark.sql(ddl(full = true))
        spark.sql(s"REFRESH MATERIALIZED VIEW $child")
        exact(spark)
        spark.sql(s"INSERT INTO $source VALUES (3),(3)")
        spark.sql(ddl(full = false))
        spark.sql(s"REFRESH MATERIALIZED VIEW $child")
        exact(spark)
        generation(spark, parent)._1 shouldBe ids.get(0)
        generation(spark, child)._1 shouldBe ids.get(1)
      }
    }
  }
}
