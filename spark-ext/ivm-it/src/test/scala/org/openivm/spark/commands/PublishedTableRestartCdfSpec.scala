package org.openivm.spark.commands

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object PublishedTableStop {
  val input                         = "default.pub_stop_input"
  val out                           = "default.pub_stop_output"
  val view                          = "default.pub_stop_mv"
  val query                         = s"SELECT k, SUM(v) AS total FROM $input GROUP BY k"
  def snapshot(spark: SparkSession) = DeltaTableVersion.registeredDeltaLogOption(spark, out).get.update()
  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = RetypeStopRestart.start(root, 0)
    spark.sql(s"CREATE TABLE $input(k INT,v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $input VALUES (1,10),(1,20),(2,30)")
    spark.sql(s"CREATE TABLE $out USING DELTA AS $query")
    val initial = snapshot(spark)
    val ddl =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('openivm.publish.table'='pub_stop_output', " +
        s"'openivm.publish.takeover'='${initial.metadata.id}@${initial.version}') REFRESH POLICY INCREMENTAL STRICT AS $query"
    Files.write(root.resolve("ddl"), ddl.getBytes("UTF-8"))
    val refresh = args(1) == "refresh"
    if (refresh) {
      spark.sql(ddl)
      spark.sql(s"INSERT INTO $input VALUES (2,20),(3,5)")
    }
    CommandConcurrencyInjection.withPublicationPoint(committed =>
      if (committed == (args(2) == "after")) Runtime.getRuntime.halt(73)
    ) {
      spark.sql(if (refresh) s"REFRESH MATERIALIZED VIEW $view" else ddl).collect()
    }
  }
}

class PublishedTableRestartCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  import PublishedTableStop._
  Seq("create" -> "before", "create" -> "after", "refresh" -> "before", "refresh" -> "after").foreach {
    case (operation, point) =>
      it(s"#177 #564 recovers a cold driver stopped $point the $operation publication without duplicating rows") {
        val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "pub-stop-")
        stopDriver(root, "org.openivm.spark.commands.PublishedTableStop", operation, point)
        StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
        val spark = RetypeStopRestart.start(root, 1)
        try {
          val ddl = new String(Files.readAllBytes(root.resolve("ddl")), "UTF-8")
          def parity(expected: String): Unit = {
            val a = spark.table(out)
            val b = spark.sql(expected)
            a.exceptAll(b).count() shouldBe 0L
            b.exceptAll(a).count() shouldBe 0L
          }
          val before = snapshot(spark)
          ddl should include(before.metadata.id)
          if (operation == "refresh" && point == "before") parity("SELECT * FROM VALUES (1,30L),(2,30L) AS t(k,total)")
          else parity(query)
          if (operation == "create") {
            spark.sql(ddl)
            snapshot(spark).version shouldBe before.version + (if (point == "before") 1L else 0L)
          } else spark.sql(s"REFRESH MATERIALIZED VIEW $view")
          parity(query)
          spark.sql(s"INSERT INTO $input VALUES (3,15),(4,10)")
          spark.sql(s"REFRESH MATERIALIZED VIEW $view")
          parity(query)
          snapshot(spark).metadata.id shouldBe before.metadata.id
        } finally {
          spark.stop()
          SparkSession.clearActiveSession()
          SparkSession.clearDefaultSession()
        }
      }
  }
}
