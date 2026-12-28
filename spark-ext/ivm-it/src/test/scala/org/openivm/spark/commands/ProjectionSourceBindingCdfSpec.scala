package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

class ProjectionSourceBindingCdfSpec extends IvmParitySpecBase("projection-source-binding") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", SourceRebinding.logStore)

  private def seeded(name: String): String = {
    val path = new File(warehouseDir, name).getAbsolutePath
    sql(s"CREATE TABLE delta.`$path` (id INT, g STRING) USING DELTA")
    sql(s"INSERT INTO delta.`$path` VALUES (0, 'seed')")
    path
  }

  private val hash = "5e1f0c2a7b3d9e4f6a8c1b2d3e4f5a6b"

  private def projection(prefix: String): (String, String, String) = {
    val home   = seeded(s"${prefix}_home")
    val source = s"${prefix}_src"
    val mv     = s"${prefix}_mv"
    spark.sql(s"CREATE TABLE $source USING DELTA LOCATION '$home'")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT id, g FROM $source"
    )
    sql(s"INSERT INTO delta.`$home` VALUES (1, 'home')")
    (home, source, mv)
  }

  it("refuses a STRICT projection whose source name moves to another table after the identity check") {
    val (home, source, mv) = projection("pbind")
    val alt                = seeded("pbind_alt")
    sql(s"INSERT INTO delta.`$alt` VALUES (1, 'alt')")
    val version = mvDataVersion(mv)
    val attempt = Try(
      CommandConcurrencyInjection.withAfterRefreshCollect(
        SourceRebinding.onNextListing(home)(SourceRebinding.repoint(spark, source, new Path(alt).toUri))
      )(refreshMv(mv))
    )
    val attempted = mvDataVersion(mv)
    sql(s"SELECT g FROM $mv").collect().map(_.getString(0)) should not contain "alt"
    SourceRebinding.disarm() shouldBe true
    SourceRebinding.repoint(spark, source, new Path(home).toUri)
    refreshMv(mv)
    assertMvCorrect(mv, s"SELECT id, g FROM $source")
    attempt.failed.map(_.getMessage).getOrElse("") should include("changed physical identity after collection")
    attempted shouldBe version
  }

  it("keeps refreshing incrementally when the source name is rebound to the same location") {
    val (home, source, mv) = projection("pbind_same")
    val receipt = CommandConcurrencyInjection.withAfterRefreshCollect(
      SourceRebinding.onNextListing(home)(SourceRebinding.repoint(spark, source, new File(home).toURI))
    )(sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head())
    SourceRebinding.disarm() shouldBe true
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT id, g FROM $source")
  }
}
