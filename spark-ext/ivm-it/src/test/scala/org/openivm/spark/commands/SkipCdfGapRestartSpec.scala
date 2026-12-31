package org.openivm.spark.commands

import java.nio.file.{Files, Path, Paths}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmInputRebaselineRequiredException}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object SkipCdfGapRestart {
  val Database = "scg719_raw"
  val Source   = s"$Database.events"
  val Dim      = "scg719_dim"
  val Strict   = "scg719_strict"
  val Switch   = "scg719_switch"
  val Auto     = "scg719_auto"
  val Views    = Seq(Strict, Switch, Auto)

  def start(root: Path, epoch: Int): SparkSession = {
    val spark = RetypeStopRestart.start(root, epoch)
    spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, Database)
    spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
    spark
  }

  def create(spark: SparkSession, name: String): Unit = {
    val policy = if (name == Auto) "" else "REFRESH POLICY INCREMENTAL STRICT"
    spark.sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name $policy AS " +
        s"SELECT d.label, SUM(s.v) AS total FROM $Source s JOIN $Dim d ON s.k=d.k GROUP BY d.label"
    ).collect()
  }

  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    args(1) match {
      case "disable" =>
        val spark = start(root, 0)
        val cdf   = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        spark.sql(s"CREATE DATABASE $Database")
        spark.sql(s"CREATE TABLE $Source (id BIGINT, k INT, v INT) USING DELTA $cdf")
        spark.sql(s"CREATE TABLE $Dim (k INT, label STRING) USING DELTA $cdf")
        spark.sql(s"INSERT INTO $Dim VALUES (1,'one'),(2,'two')")
        spark.sql(s"INSERT INTO $Source VALUES (1,1,10),(2,2,20)")
        Views.foreach(create(spark, _))
        spark.sql(s"ALTER TABLE $Source SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
        spark.sql(s"INSERT INTO $Source VALUES (3,1,30)")
        spark.sql(s"DELETE FROM $Source WHERE id=1")
        Runtime.getRuntime.halt(73)
      case "repair" =>
        val spark = start(root, 1)
        Views.foreach { name =>
          try {
            create(spark, name)
            throw new AssertionError(s"$name accepted a disabled feed")
          } catch {
            case disabled: DeltaInputs.ChangeFeedDisabled =>
              require(disabled.getMessage.contains(Source) && disabled.getMessage.contains("ALTER TABLE"))
          }
        }
        spark.sql(s"ALTER TABLE $Source SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
        CommandConcurrencyInjection.withBeforeRefreshFinalize(Runtime.getRuntime.halt(73)) {
          spark.sql(s"REFRESH MATERIALIZED VIEW $Auto").collect()
        }
    }
  }
}

class SkipCdfGapRestartSpec extends RetypeStopRestartScenarios(backing = true) {
  import SkipCdfGapRestart._

  it("recovers a database skip-listed grouped join by RESUME, AUTO, or switching policy, retaining deleted rows") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "scg719-")
    Seq("disable", "repair").foreach { phase =>
      stopDriver(root, "org.openivm.spark.commands.SkipCdfGapRestart", phase)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    }
    val spark = start(root, 2)
    def same(actual: DataFrame, expected: DataFrame): Unit =
      (actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L))
    def expected(one: Int) = spark.sql(s"SELECT * FROM VALUES ('one',${one}L),('two',20L) AS t(label,total)")
    try {
      val refused = intercept[OpenIvmInputRebaselineRequiredException] {
        spark.sql(s"REFRESH MATERIALIZED VIEW $Strict").collect()
      }
      refused.getMessage should include("RESUME INPUTS")
      same(spark.table(Strict), expected(10))
      spark.sql(s"ALTER MATERIALIZED VIEW $Strict RESUME INPUTS FROM CURRENT SNAPSHOT")
      spark.sql(s"ALTER MATERIALIZED VIEW $Switch SET REFRESH POLICY AUTO")
      Seq(Switch, Auto).foreach(name => spark.sql(s"REFRESH MATERIALIZED VIEW $name"))
      Views.foreach { name =>
        val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
        meta.refreshPolicy.sql shouldBe (if (name == Strict) "INCREMENTAL STRICT" else "AUTO")
        same(spark.table(name), expected(40))
        val feed = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 1L)
          .load(meta.location)
        def images(types: String) = feed.where(s"_change_type IN ($types)").select("label", "total")
        same(expected(10).union(images("'insert','update_postimage'")), expected(40).union(images("'delete','update_preimage'")))
      }
      spark.sql(s"INSERT INTO $Source VALUES (4,1,5),(4,1,5)")
      Views.foreach { name =>
        spark.sql(s"REFRESH MATERIALIZED VIEW $name")
        same(spark.table(name), expected(50))
      }
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
