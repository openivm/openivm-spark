package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

class DeltaInputBindingSpec extends IvmParitySpecBase("delta-input-binding") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", SourceRebinding.logStore)

  private val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
  private val hash    = "0123456789abcdef0123456789abcdef"
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  /** A marked view over `source` at `home`, and a byte copy `alt` of `home` that shares its table ID. Both received
    * one different append at the same version.
    */
  private def copies(prefix: String): (String, String, String, String) = {
    val home   = new File(warehouseDir, s"${prefix}_home").getAbsolutePath
    val alt    = new File(warehouseDir, s"${prefix}_alt").getAbsolutePath
    val source = s"${prefix}_src"
    val mv     = s"${prefix}_mv"
    sql(s"CREATE TABLE $source (id INT, g STRING) USING DELTA LOCATION '$home'")
    sql(s"INSERT INTO $source VALUES (0, 'seed')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT id, g FROM $source $options"
    ).collect()
    SourceRebinding.copyTable(home, alt)
    sql(s"INSERT INTO $source VALUES (1, 'home')")
    sql(s"INSERT INTO delta.`$alt` VALUES (1, 'alt')")
    (home, alt, source, mv)
  }

  private def repointedAfterCapture(home: String, alt: String, source: String, afterWrite: Boolean)(
      refresh: => Unit
  ): Try[Unit] = Try(
    CommandConcurrencyInjection.withBeforeRefreshCapture(
      SourceRebinding.onNextListing(home)(SourceRebinding.repoint(spark, source, new Path(alt).toUri))
    ) {
      CommandConcurrencyInjection.withAfterRefreshCollect(
        SourceRebinding.repoint(spark, source, new Path(home).toUri)
      ) {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(
          if (afterWrite) SourceRebinding.repoint(spark, source, new Path(alt).toUri)
        )(refresh)
      }
    }
  )

  private def refusesCopy(prefix: String, afterWrite: Boolean): Unit = {
    val (home, alt, source, mv) = copies(prefix)
    val version                 = mvDataVersion(mv)
    val attempt                 = repointedAfterCapture(home, alt, source, afterWrite)(guarded(mv))
    val attempted               = mvDataVersion(mv)
    sql(s"SELECT g FROM $mv").collect().map(_.getString(0)) should not contain "alt"
    SourceRebinding.disarm() shouldBe true
    SourceRebinding.repoint(spark, source, new Path(home).toUri)
    guarded(mv)
    assertMvCorrect(mv, s"SELECT id, g FROM $source")
    attempt.failed.map(_.getMessage).getOrElse("") should include("changed physical Delta identity")
    attempted shouldBe version
  }

  it("refuses a same-ID byte copy that the source name pointed at during collection") {
    refusesCopy("dibind_read", afterWrite = false)
  }

  it("refuses before writing the target when the source name moves again after the write") {
    refusesCopy("dibind_final", afterWrite = true)
  }

  it("keeps refreshing incrementally when the source name is rebound to the same location") {
    val (home, _, source, mv) = copies("dibind_same")
    val receipt = CommandConcurrencyInjection.withBeforeRefreshCapture(
      SourceRebinding.onNextListing(home)(SourceRebinding.repoint(spark, source, new File(home).toURI))
    )(guarded(mv))
    SourceRebinding.disarm() shouldBe true
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT id, g FROM $source")
  }
}
