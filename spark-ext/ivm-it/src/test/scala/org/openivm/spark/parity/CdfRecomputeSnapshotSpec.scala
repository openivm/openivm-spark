package org.openivm.spark.parity

import java.io.File

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.DeltaCommitClassifier
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A source commit that lands while a CDF refresh recomputes must be applied exactly once. */
class CdfRecomputeSnapshotSpec extends IvmParitySpecBase("cdf-recompute-snapshot") with CdfMode {

  private def body(src: String): String = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"

  private def create(src: String, mv: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL AS ${body(src)}")

  private def refreshWithConcurrentCommit(mv: String, src: String): Unit = {
    var fired = false
    CommandConcurrencyInjection.withAfterRefreshCollect {
      if (!fired) {
        fired = true
        sql(s"INSERT INTO $src VALUES (1, 100)")
      }
    }(refreshMv(mv))
    fired shouldBe true
    assertMvCorrect(mv, body(src))
    sql(s"INSERT INTO $src VALUES (2, 7)")
    refreshMv(mv)
    assertMvCorrect(mv, body(src))
  }

  it("recomputes after change-feed loss without re-applying a commit made during the refresh") {
    val src = "crs_log_src"
    val mv  = "crs_log_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval' = '2')")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    create(src, mv)
    sql(s"INSERT INTO $src VALUES (1, 1)")
    sql(s"INSERT INTO $src VALUES (3, 30)")
    sql(s"INSERT INTO $src VALUES (2, 2)")
    val latest = DeltaCommitClassifier.latestVersion(spark, s"default.$src")
    latest % 2L shouldBe 0L
    val location  = spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(src))
    val Versioned = """^(\d{20})\..*""".r
    new File(new File(location.location), "_delta_log").listFiles().toSeq.foreach { file =>
      file.getName match {
        case Versioned(version) if version.toLong < latest => file.delete() shouldBe true
        case _                                             =>
      }
    }
    DeltaLog.clearCache()
    refreshWithConcurrentCommit(mv, src)
  }

  it("recomputes a replaced source without re-applying a commit made during the refresh") {
    val src = "crs_replace_src"
    val mv  = "crs_replace_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    create(src, mv)
    sql(s"INSERT OVERWRITE TABLE $src VALUES (1, 5), (3, 30)")
    refreshWithConcurrentCommit(mv, src)
  }
}
