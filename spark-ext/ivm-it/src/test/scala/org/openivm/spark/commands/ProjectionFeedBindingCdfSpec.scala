package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, MvProjectionSource}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ProjectionFeedBindingCdfSpec extends IvmParitySpecBase("projection-feed-binding") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private def check(prefix: String, union: Boolean = false, netZero: Boolean = false, late: Boolean = false): Unit = {
    val source = s"${prefix}_src"
    val raw    = s"${prefix}_raw"
    val quiet  = s"${prefix}_quiet"
    val mv     = s"${prefix}_mv"
    val path   = new File(warehouseDir, s"${prefix}_shared").getAbsolutePath
    val direct = s"CREATE TABLE $source USING DELTA LOCATION '$path'"
    val seed   = if (netZero) -1 else 1
    val query  = s"SELECT id FROM $source" + (if (union) s" UNION ALL SELECT id FROM $quiet" else "")
    sql(s"CREATE TABLE $raw (id INT) USING DELTA LOCATION '$path'")
    spark.sql(direct)
    sql(s"INSERT INTO $raw VALUES ($seed)")
    if (union) sql(s"CREATE TABLE $quiet USING DELTA AS SELECT 9 AS id")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    def meta    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val before  = meta
    def cursors = CdfWatermarkCatalog.getAll(spark, mv, before.sourceTables)
    val saved   = cursors

    def rebind(): Unit = {
      spark.sql(s"DROP TABLE $source")
      spark.sql(s"CREATE VIEW $source AS SELECT id FROM $raw WHERE id > 0")
    }
    if (!late) rebind()
    if (netZero) {
      sql(s"UPDATE $raw SET id = -2")
      sql(s"UPDATE $raw SET id = -1")
    } else {
      sql(s"INSERT INTO $raw VALUES (-1), (-1)")
      if (union && spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.CdfUnionEnabledKey, false))
        sql(s"INSERT INTO $quiet VALUES (10)")
    }
    val failure = intercept[IllegalArgumentException] {
      if (late) CommandConcurrencyInjection.withBeforeRefreshFinalize(rebind())(refreshMv(mv))
      else refreshMv(mv)
    }
    cursors shouldBe saved
    mvDataVersion(mv) shouldBe before.lastVersion
    meta shouldBe before
    failure.getMessage should include("whole Delta")

    spark.sql(s"DROP VIEW $source")
    spark.sql(direct)
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("refuses a filtered same-log source before registering an ordinary projection feed") {
    check("pfb_plain")
  }

  it("refuses a filtered same-log source in a UNION ALL arm with a quiet peer") {
    check("pfb_union", union = true)
  }

  it("refuses a filtered same-log source before a net-zero cursor advance") {
    check("pfb_net", netZero = true)
  }

  it("rechecks a filtered same-log source after the net-zero probe before consuming the cut") {
    check("pfb_late", netZero = true, late = true)
  }

  it("checks the generated public projection body even when the marker survives a redefinition") {
    val parent = "pfb_parent"
    val child  = "pfb_child"
    val query  = "SELECT DISTINCT k FROM pfb_items"
    sql("CREATE TABLE pfb_items (k INT) USING DELTA")
    sql("INSERT INTO pfb_items VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $parent")
    val original = MvProjectionSource
      .projectionView(spark, parent)
      .flatMap(_.desc.viewText)
      .getOrElse(fail("Expected a generated public view over DISTINCT state"))
    sql("INSERT INTO pfb_items VALUES (-1), (-1)")
    refreshMv(parent)
    def meta    = MvCatalog.lookup(spark, TableIdentifier(child)).get
    val before  = meta
    def cursors = CdfWatermarkCatalog.getAll(spark, child, before.sourceTables)
    val saved   = cursors
    def redefine(body: String): Unit = {
      spark.sql(s"ALTER VIEW $parent AS $body")
      spark.sql(s"ALTER VIEW $parent SET TBLPROPERTIES ('${MvProjectionSource.CatalogProperty}'='true')")
    }
    for (body <- Seq(s"$original WHERE k > 0", s"SELECT k + 1 AS k FROM ($original)")) {
      redefine(body)
      intercept[IllegalArgumentException](refreshMv(child)).getMessage should include("whole Delta")
      meta shouldBe before
      cursors shouldBe saved
      mvDataVersion(child) shouldBe before.lastVersion
    }
    redefine(original)
    refreshMv(child)
    assertMvCorrect(child, query)
  }

  it("rejects a restricted or historical Delta scan even when it shares the collected log") {
    val name = "pfb_partitioned"
    sql(s"CREATE TABLE $name (id INT, part INT) USING DELTA PARTITIONED BY (part)")
    sql(s"INSERT INTO $name VALUES (1, 1), (2, 2)")
    val end       = DeltaTableVersion.requireSnapshot(spark, name)
    val path      = end.deltaLog.dataPath.toString
    val partition = spark.read.format("delta").load(s"$path/part=1")
    val pinned    = spark.read.format("delta").option("versionAsOf", end.version).load(path)
    for (input <- Seq(partition, pinned)) {
      intercept[IllegalArgumentException] {
        CdfCreateSnapshots.verifyProjectionFeed(name, input, end, None)
      }.getMessage should include("whole Delta")
    }
    CdfCreateSnapshots.verifyProjectionFeed(name, spark.table(name), end, None)
  }

  for (union <- Seq(false, true)) {
    val route = if (union) "checked UNION" else "direct"
    it(s"refuses a filtered same-log source with $route appends enabled") {
      restartSpark(
        extraSparkConf ++ Map(
          AppendOnlyProjection.EnabledKey         -> "true",
          AppendOnlyProjection.CdfUnionEnabledKey -> "true"
        )
      )
      check(if (union) "pfb_fast_union" else "pfb_fast", union = union)
    }
  }
}
