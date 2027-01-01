package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaCommitClassifier, DeltaSourceChanges, FeatureGate, MvCatalog}
import org.openivm.spark.common.OpenIvmInputRebaselineRequiredException
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object SkipCdfGapRestart {
  val Source = "scg719_raw.events"
  val Views  = Seq("scg719_strict", "scg719_switch", "scg719_auto")

  def configure(spark: SparkSession): Unit = {
    spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, "scg719_raw")
    spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
  }

  def main(args: Array[String]): Unit = {
    val spark = RetypeStopRestart.start(Paths.get(args(0)), 0)
    configure(spark)
    val cdf = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    spark.sql("CREATE DATABASE scg719_raw")
    spark.sql(s"CREATE TABLE $Source USING DELTA $cdf AS SELECT * FROM VALUES (1,10),(2,20) t(k,v)")
    spark.sql(s"CREATE TABLE scg719_dim USING DELTA $cdf AS SELECT * FROM VALUES (1,'one'),(2,'two') t(k,label)")
    val body = s"SELECT d.label, SUM(s.v) AS total FROM $Source s JOIN scg719_dim d ON s.k=d.k GROUP BY d.label"
    Views.init.foreach(name => RetypeStopRestart.create(spark, name, body, ifNotExists = true))
    val auto = s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${Views.last} AS $body"
    spark.sql(auto)
    spark.sql(s"ALTER TABLE $Source SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
    require(scala.util.Try(spark.sql(auto).collect()).failed.get.isInstanceOf[DeltaInputs.ChangeFeedDisabled])
    spark.sql(s"INSERT INTO $Source VALUES (1,30)")
    spark.sql(s"DELETE FROM $Source WHERE v=10")
    spark.sql(s"ALTER TABLE $Source SET $cdf")
    CommandConcurrencyInjection.withBeforeRefreshFinalize(Runtime.getRuntime.halt(73)) {
      spark.sql(s"REFRESH MATERIALIZED VIEW ${Views.last}").collect()
    }
  }
}

private[commands] object SkipResetRestart {
  val Source = "sr684_source"
  val View   = "sr684_mv"
  val Child  = "sr716_child"
  val Retry  = s"REFRESH MATERIALIZED VIEW $View EXPECT QUERY HASH '${RetypeStopRestart.Hash}' IF EXISTS"

  def refresh(spark: SparkSession): Unit = {
    spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
    spark.sql(s"REFRESH MATERIALIZED VIEW $View").collect()
    ()
  }

  def refusal(error: Throwable): DeltaSourceChanges.DestructiveReset =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case reset: DeltaSourceChanges.DestructiveReset => reset }
      .getOrElse(throw error)

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = RetypeStopRestart.start(root, 0, incrementalSync = args.lift(2).map(_.toBoolean))
    val crash = args.lift(1)
    spark.sql(s"CREATE TABLE $Source (k INT, v INT) USING DELTA")
    val seed = if (crash.nonEmpty) "(1,10),(1,10),(2,20)" else "(1,10),(2,20)"
    spark.sql(s"INSERT INTO $Source VALUES $seed")
    RetypeStopRestart.create(
      spark,
      View,
      s"SELECT k, v FROM $Source WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    if (crash.nonEmpty) RetypeStopRestart.create(spark, Child, s"SELECT k, v FROM $View")
    spark.sql(s"DELETE FROM $Source WHERE k = 1")
    refresh(spark)
    if (crash.isEmpty) spark.sql(s"CREATE OR REPLACE TABLE $Source USING DELTA AS SELECT 3 AS k, 30 AS v")
    else {
      spark.sql(s"INSERT INTO $Source VALUES (4,40)")
      refresh(spark)
      spark.sql(s"INSERT OVERWRITE TABLE $Source VALUES (3,30),(3,30)")
    }
    try refresh(spark)
    catch {
      case error: Exception =>
        val reset = refusal(error)
        require(reset.deletedRows == (if (crash.nonEmpty) 4L else 2L))
        Files.write(root.resolve("receipt"), reset.acceptance.getBytes(StandardCharsets.UTF_8))
        spark.conf.set(FeatureGate.SkipAcceptResetKey, reset.acceptance)
        def halt(): Unit     = Runtime.getRuntime.halt(73)
        def approved(): Unit = spark.sql(Retry).collect()
        crash match {
          case None               => halt()
          case Some("finalize")   => CommandConcurrencyInjection.withBeforeRefreshFinalize(halt())(approved())
          case Some("retirement") => CommandConcurrencyInjection.withAfterRetainedRetire(halt())(approved())
          case Some(other)        => throw new IllegalArgumentException(other)
        }
    }
  }
}

class SkipResetRestartCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  import SkipResetRestart._

  private def restart(driver: String, args: String*)(check: (SparkSession, Path) => Unit): Unit = {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "sr684-")
    stopDriver(root, s"org.openivm.spark.commands.$driver", args: _*)
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark = RetypeStopRestart.start(root, 1, incrementalSync = args.lift(1).map(_.toBoolean))
    try check(spark, root)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def same(actual: DataFrame, expected: DataFrame): Unit =
    (actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L))

  it("#719 retains skipped deletes through AUTO driver loss, STRICT RESUME and switching to AUTO") {
    import SkipCdfGapRestart.{Views, configure}
    restart("SkipCdfGapRestart") { (spark, _) =>
      configure(spark)
      def expected(one: Int)      = spark.sql(s"SELECT * FROM VALUES ('one',${one}L),('two',20L) AS t(label,total)")
      def run(name: String): Unit = spark.sql(s"REFRESH MATERIALIZED VIEW $name").collect()
      intercept[OpenIvmInputRebaselineRequiredException](run(Views.head)).getMessage should include("RESUME INPUTS")
      same(spark.table(Views.head), expected(10))
      spark.sql(s"ALTER MATERIALIZED VIEW ${Views.head} RESUME INPUTS FROM CURRENT SNAPSHOT")
      spark.sql("ALTER MATERIALIZED VIEW scg719_switch SET REFRESH POLICY AUTO")
      Views.tail.foreach(run)
      Views.foreach { name =>
        val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
        meta.refreshPolicy.sql shouldBe (if (name == Views.head) "INCREMENTAL STRICT" else "AUTO")
        same(spark.table(name), expected(40))
        val feed = spark.sql(s"SELECT * FROM table_changes_by_path('${meta.location}', 1, ${meta.lastVersion})")
        def images(types: String) = feed.where(s"_change_type IN ($types)").select("label", "total")
        same(
          expected(10).union(images("'insert','update_postimage'")),
          expected(40).union(images("'delete','update_preimage'"))
        )
      }
      spark.sql(s"INSERT INTO ${SkipCdfGapRestart.Source} VALUES (1,5),(1,5)")
      Views.foreach { name =>
        run(name)
        same(spark.table(name), expected(50))
      }
    }
  }

  private def receipt(root: Path) = new String(Files.readAllBytes(root.resolve("receipt")), StandardCharsets.UTF_8)

  it("restores the unchanged accepted cut after a refusal and accepts that same reset once in a fresh JVM") {
    restart("SkipResetRestart") { (spark, root) =>
      val token = receipt(root)
      refusal(intercept[Exception](refresh(spark))).acceptance shouldBe token
      same(spark.table(View), spark.sql("SELECT * FROM VALUES (1, 10), (2, 20) AS t(k, v)"))
      spark.conf.set(FeatureGate.SkipAcceptResetKey, token)
      refresh(spark)
      spark.conf.unset(FeatureGate.SkipAcceptResetKey)
      spark.sql(s"INSERT INTO $Source VALUES (4, 40)")
      refresh(spark)
      same(spark.table(View), spark.table(Source))
    }
  }

  Seq("finalize" -> false, "finalize" -> true, "retirement" -> true).foreach { case (step, v3) =>
    it(s"#716 publishes an approved reset after driver loss at $step with V${if (v3) 3 else 2} state") {
      restart("SkipResetRestart", step, v3.toString) { (spark, root) =>
        val token = receipt(root)
        val path  = MvCatalog.lookup(spark, TableIdentifier(View)).get.location
        val tag   = spark.sql(s"DESCRIBE HISTORY delta.`$path` LIMIT 1").head().getAs[String]("userMetadata")
        DeltaCommitClassifier.marker(tag) shouldBe DeltaCommitClassifier.FullRecomputeCdfCommit
        DeltaCommitClassifier.refreshEvidence(tag).flatMap(RefreshCommitEvidence.intentOf).get should include(token)
        same(spark.table(View), spark.table(Source))
        same(spark.table(Child), spark.sql("SELECT * FROM VALUES (1,10),(1,10),(2,20) AS t(k,v)"))
        spark.sql(s"INSERT INTO $Source VALUES (5,50),(5,50)")
        spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
        spark.sql(Retry).collect()
        spark.sql(s"REFRESH MATERIALIZED VIEW $Child")
        val after = spark.sql("SELECT * FROM VALUES (3,30),(3,30),(5,50),(5,50) AS t(k,v)")
        Seq(View, Child).foreach(name => same(spark.table(name), after))
        spark.conf.set(FeatureGate.SkipAcceptResetKey, token)
        spark.sql(s"INSERT OVERWRITE TABLE $Source VALUES (6,60)")
        val next = refusal(intercept[Exception](spark.sql(Retry).collect()))
        next.acceptance should not be token
        next.deletedRows shouldBe 4L
        same(spark.table(View), after)
      }
    }
  }
}
