package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaCommitClassifier, DeltaSourceChanges, FeatureGate, MvCatalog}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object SkipResetRestart {
  val Source = "sr684_source"
  val View   = "sr684_mv"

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
    val root      = Paths.get(args(0))
    val spark     = RetypeStopRestart.start(root, 0, incrementalSync = args.lift(2).map(_.toBoolean))
    val stopWrite = args.lift(1)
    spark.sql(s"CREATE TABLE $Source (k INT, v INT) USING DELTA")
    val seed = if (stopWrite.isDefined) "(1,10),(1,10),(2,20)" else "(1,10),(2,20)"
    spark.sql(s"INSERT INTO $Source VALUES $seed")
    RetypeStopRestart.create(
      spark,
      View,
      s"SELECT k, v FROM $Source WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    stopWrite.foreach(_ => RetypeStopRestart.create(spark, View + "_child", s"SELECT k, v FROM $View"))
    spark.sql(s"DELETE FROM $Source WHERE k = 1")
    refresh(spark)
    if (stopWrite.nonEmpty) {
      spark.sql(s"INSERT INTO $Source VALUES (4, 40)")
      refresh(spark)
      spark.sql(s"INSERT OVERWRITE TABLE $Source VALUES (3, 30), (3, 30)")
    } else spark.sql(s"CREATE OR REPLACE TABLE $Source USING DELTA AS SELECT 3 AS k, 30 AS v")
    try refresh(spark)
    catch {
      case error: Exception =>
        val reset = refusal(error)
        require(reset.deletedRows == (if (stopWrite.nonEmpty) 4L else 2L))
        Files.write(root.resolve("receipt"), reset.acceptance.getBytes(StandardCharsets.UTF_8))
        def halt(): Unit = Runtime.getRuntime.halt(73)
        spark.conf.set(FeatureGate.SkipAcceptResetKey, reset.acceptance)
        def approved(): Unit =
          spark
            .sql(s"REFRESH MATERIALIZED VIEW $View EXPECT QUERY HASH '${RetypeStopRestart.Hash}' IF EXISTS")
            .collect()
        stopWrite match {
          case Some("finalize")   => CommandConcurrencyInjection.withBeforeRefreshFinalize(halt())(approved())
          case Some("retirement") => CommandConcurrencyInjection.withAfterRetainedRetire(halt())(approved())
          case None               => halt()
          case Some(other)        => throw new IllegalArgumentException(other)
        }
    }
  }
}

class SkipResetRestartCdfSpec extends RetypeStopRestartScenarios(backing = true) {
  import SkipResetRestart._

  Seq("finalize" -> false, "finalize" -> true, "retirement" -> true).foreach { case (step, v3) =>
    it(s"publishes an approved reset after driver loss at $step with V${if (v3) 3 else 2} state") {
      val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "sr716-")
      stopDriver(root, "org.openivm.spark.commands.SkipResetRestart", step, v3.toString)
      StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
      val spark = RetypeStopRestart.start(root, 1, incrementalSync = Some(v3))
      def correct(view: String, values: String): Unit = {
        val actual   = spark.table(view).select("k", "v")
        val expected = spark.sql(s"SELECT * FROM VALUES $values AS t(k,v)")
        (actual.exceptAll(expected).count(), expected.exceptAll(actual).count()) shouldBe ((0L, 0L))
      }
      try {
        val old  = new String(Files.readAllBytes(root.resolve("receipt")), StandardCharsets.UTF_8)
        val meta = MvCatalog.lookup(spark, TableIdentifier(View)).get
        val metadata =
          spark.sql(s"DESCRIBE HISTORY delta.`${meta.location}` LIMIT 1").head().getAs[String]("userMetadata")
        DeltaCommitClassifier.marker(metadata) shouldBe DeltaCommitClassifier.FullRecomputeCdfCommit
        val json   = new ObjectMapper()
        val intent = DeltaCommitClassifier.refreshEvidence(metadata).flatMap(RefreshCommitEvidence.intentOf).get
        val cut    = json.readTree(json.readTree(intent).get("cut").asText())
        val audit  = cut.get("sources").get(0).get("accepted_reset")
        audit.get("acceptance").asText() shouldBe old
        audit.get("from_version").asLong() shouldBe 3L
        audit.get("to_version").asLong() shouldBe 4L
        correct(View, "(3,30),(3,30)")
        correct(View + "_child", "(1,10),(1,10),(2,20)")
        spark.sql(s"INSERT INTO $Source VALUES (5,50),(5,50)")
        spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
        def guarded(): Unit =
          spark
            .sql(s"REFRESH MATERIALIZED VIEW $View EXPECT QUERY HASH '${RetypeStopRestart.Hash}' IF EXISTS")
            .collect()
        guarded()
        val after = "(3,30),(3,30),(5,50),(5,50)"
        correct(View, after)
        spark.sql(s"REFRESH MATERIALIZED VIEW ${View}_child")
        correct(View + "_child", after)
        spark.conf.set(FeatureGate.SkipAcceptResetKey, old)
        spark.sql(s"INSERT OVERWRITE TABLE $Source VALUES (6,60)")
        val next = refusal(intercept[Exception](guarded()))
        next.acceptance should not be old
        next.deletedRows shouldBe 4L
        correct(View, after)
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }

  it("restores the unchanged accepted cut after a refusal and accepts that same reset once in a fresh JVM") {
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "sr684-")
    stopDriver(root, "org.openivm.spark.commands.SkipResetRestart")
    StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("sync"))
    val spark = RetypeStopRestart.start(root, 1)
    def correct(query: String): Unit = {
      val actual   = spark.table(View)
      val expected = spark.sql(query)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    try {
      val token = new String(Files.readAllBytes(root.resolve("receipt")), StandardCharsets.UTF_8)
      refusal(intercept[Exception](refresh(spark))).acceptance shouldBe token
      correct("SELECT * FROM VALUES (1, 10), (2, 20) AS t(k, v)")
      spark.conf.set(FeatureGate.SkipAcceptResetKey, token)
      refresh(spark)
      spark.conf.unset(FeatureGate.SkipAcceptResetKey)
      spark.sql(s"INSERT INTO $Source VALUES (4, 40)")
      refresh(spark)
      correct(s"SELECT * FROM $Source")
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
}
