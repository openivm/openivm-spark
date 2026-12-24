package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{ChangeWatermark, DeltaCommitClassifier, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** A refresh that recomputes the rows of affected keys reads its inputs where the changes it applies end. A write that
  * another session commits after the refresh collected its changes stays pending: the refresh publishes its query at
  * the cut it records, and the next refresh applies the write exactly once.
  */
abstract class RecomputeCollectedCutBase(slug: String, program: Boolean, cdf: Boolean) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  override protected def compiledProgramOnly: Boolean = program

  protected def prefix: String

  private val hash = "0123456789abcdef0123456789abcdef"

  private val shapes: Seq[(String, String, String => String)] = Seq(
    (
      "having",
      "AGGREGATE_HAVING",
      src => s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k HAVING SUM(v) > 15"
    ),
    ("distinct", "GROUP_RECOMPUTE", src => s"SELECT k, COUNT(DISTINCT v) AS d FROM $src GROUP BY k"),
    ("extrema", "AGGREGATE_GROUP", src => s"SELECT k, MIN(v) AS low, MAX(v) AS top FROM $src GROUP BY k"),
    ("scalar", "SIMPLE_AGGREGATE", src => s"SELECT MIN(v) AS low, MAX(v) AS top, COUNT(*) AS n FROM $src WHERE k = 1"),
    (
      "window",
      "WINDOW_PARTITION",
      src => s"SELECT id, k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, id) AS rn FROM $src"
    )
  )

  private def metadata(mv: String) = MvCatalog.lookup(spark, TableIdentifier(mv)).get

  // Under CDF the cut is the version the view records for its source. Staging records it as the changes it consumed,
  // which the refreshes after the race check: the late write is the one change still pending.
  private def assertCursor(mv: String, version: Long): Unit =
    if (cdf) {
      val meta = metadata(mv)
      meta.changeWatermarks shouldBe meta.sourceTables.map(_ -> ChangeWatermark.DeltaVersion(version)).toMap
    }

  private def guarded(mv: String): String = {
    if (program) IvmParitySpecBase.keepCompiledProgram(spark, mv)
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
  }

  /** Runs `refresh` while another session commits `dml` after the refresh collected its changes. */
  private def afterCollect[A](dml: String)(refresh: => A): A = {
    var fired = false
    val result = CommandConcurrencyInjection.withAfterRefreshCollect {
      if (!fired) {
        fired = true
        val other   = spark.newSession()
        var failure = Option.empty[Throwable]
        val writer  = new Thread(() => failure = Try(other.sql(dml).collect()).failed.toOption)
        writer.start()
        writer.join(120000L)
        writer.isAlive shouldBe false
        failure.foreach(error => throw error)
      }
    }(refresh)
    fired shouldBe true
    result
  }

  for ((shape, strategy, body) <- shapes; strict <- Seq(false, true)) {
    val policy = if (strict) "INCREMENTAL STRICT" else "AUTO"
    it(s"publishes a $strategy view ($shape) at its cut while a write lands after collection under $policy") {
      val tag = s"${prefix}_${shape}_${if (strict) "s" else "a"}"
      val src = s"${tag}_src"
      val mv  = s"${tag}_mv"
      sql(s"CREATE TABLE $src (id INT, k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 1, 10), (2, 1, 20), (8, 1, 70), (3, 2, 5), (6, 3, 7)")
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS ${body(src)}"
      )
      metadata(mv).refreshTypeName shouldBe strategy
      sql(s"DELETE FROM $src WHERE id = 1")
      sql(s"INSERT INTO $src VALUES (4, 2, 30)")
      val version = DeltaCommitClassifier.latestVersion(spark, s"default.$src")
      spark.sql(s"SELECT * FROM $src VERSION AS OF $version").createOrReplaceTempView(s"${tag}_cut")

      // The late write changes group 1, which the collected changes also changed, and group 3, which they did not.
      afterCollect(s"UPDATE $src SET v = v + 50 WHERE id IN (2, 6)")(guarded(mv)) shouldBe "incremental_executed"
      assertMvCorrect(mv, body(s"${tag}_cut"))
      assertCursor(mv, version)

      guarded(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, body(src))
      guarded(mv) shouldBe "no_pending_deltas"
      assertMvCorrect(mv, body(src))
    }
  }
}

class RecomputeCollectedCutCdfSpec
    extends RecomputeCollectedCutBase("recompute-cut-cdf", program = false, cdf = true)
    with CdfMode {
  override protected def prefix: String = "rcut_cdf"
}

class RecomputeCollectedCutCdfProgramSpec
    extends RecomputeCollectedCutBase("recompute-cut-cdf-program", program = true, cdf = true)
    with CdfMode {
  override protected def prefix: String = "rcut_cdfp"
}

class RecomputeCollectedCutInterceptSpec
    extends RecomputeCollectedCutBase("recompute-cut-intercept", program = false, cdf = false)
    with InterceptMode {
  override protected def prefix: String = "rcut_int"
}

class RecomputeCollectedCutInterceptProgramSpec
    extends RecomputeCollectedCutBase("recompute-cut-intercept-program", program = true, cdf = false)
    with InterceptMode {
  override protected def prefix: String = "rcut_intp"
}
