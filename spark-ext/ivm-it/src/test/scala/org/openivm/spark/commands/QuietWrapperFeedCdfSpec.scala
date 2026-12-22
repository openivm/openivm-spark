package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  FeatureGate,
  MvCatalog,
  MvProjectionSource,
  RefreshPolicy,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A registered HAVING/Top-K public view that is quiet in a UNION refresh supplies no change rows,
  * so it is checked as its registered wrapper rather than as a raw Delta feed.
  */
class QuietWrapperFeedCdfSpec extends IvmParitySpecBase("quiet-wrapper-feed") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private val hash = "4d2c6e8a0b1f3e5d7c9a2b4f6e8d0c1a"

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private case class Fixture(parent: String, quiet: String, child: String, query: String)

  /** A FULL parent switched to INCREMENTAL behind an incremental UNION child, with that transition consumed. */
  private def setup(prefix: String, having: Boolean, parentFirst: Boolean = true): Fixture = {
    val source = s"${prefix}_src"
    val parent = s"${prefix}_p"
    val quiet  = s"${prefix}_q"
    val child  = s"${prefix}_child"
    val props  = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash')"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES " + (if (having) "(1), (1), (2)" else "(1), (2)"))
    val body =
      if (having) s"SELECT id, COUNT(*) AS n FROM $source GROUP BY id HAVING COUNT(*) >= 2"
      else s"SELECT id FROM $source ORDER BY id LIMIT 1"
    sql(s"CREATE MATERIALIZED VIEW $parent $props REFRESH POLICY FULL AS $body")
    sql(s"CREATE TABLE $quiet (id INT) USING DELTA")
    val arms  = Seq(s"SELECT id FROM $parent", s"SELECT id FROM $quiet")
    val query = (if (parentFirst) arms else arms.reverse).mkString(" UNION ALL ")
    sql(s"CREATE MATERIALIZED VIEW $child $props REFRESH POLICY INCREMENTAL AS $query")
    MvCatalog.lookup(spark, TableIdentifier(child)).get.refreshType shouldBe RefreshTypeCode.SimpleProjection
    sql(s"ALTER MATERIALIZED VIEW $parent SET REFRESH POLICY INCREMENTAL").collect()
    MvCatalog.lookup(spark, TableIdentifier(parent)).get.refreshPolicy shouldBe RefreshPolicy.Incremental
    MvProjectionSource.isProjection(spark, parent) shouldBe false
    refresh(child)
    assertMvCorrect(child, query)
    Fixture(parent, quiet, child, query)
  }

  for (having <- Seq(false, true); parentFirst <- Seq(true, false)) {
    val shape = if (having) "HAVING" else "Top-K"
    val arm   = if (parentFirst) "first" else "second"
    it(s"keeps a quiet $shape wrapper as the $arm UNION arm while only its peer appends") {
      val f = setup(s"qwf_${if (having) "h" else "t"}${if (parentFirst) 1 else 2}", having, parentFirst)
      for (value <- Seq(7, 8)) {
        sql(s"INSERT INTO ${f.quiet} VALUES ($value)")
        refresh(f.child) shouldBe "incremental_executed"
        assertMvCorrect(f.child, f.query)
      }
      MvCatalog.lookup(spark, TableIdentifier(f.child)).get.refreshType shouldBe RefreshTypeCode.SimpleProjection
    }
  }

  it("keeps a quiet wrapper through a net-zero peer change and a later append") {
    val f = setup("qwf_net", having = false)
    sql(s"INSERT INTO ${f.quiet} VALUES (5)")
    sql(s"DELETE FROM ${f.quiet} WHERE id = 5")
    refresh(f.child) should not be "full_refresh_executed"
    assertMvCorrect(f.child, f.query)
    sql(s"INSERT INTO ${f.quiet} VALUES (7)")
    refresh(f.child) shouldBe "incremental_executed"
    assertMvCorrect(f.child, f.query)
  }

  it("records target maintenance with a quiet wrapper source") {
    val f = setup("qwf_opt", having = true)
    for (value <- Seq(7, 8)) {
      sql(s"INSERT INTO ${f.quiet} VALUES ($value)")
      refresh(f.child) shouldBe "incremental_executed"
    }
    val location = MvCatalog.lookup(spark, TableIdentifier(f.child)).get.location
    spark.sql(s"OPTIMIZE delta.`$location`").collect()
    val optimized = DeltaLog.forTable(spark, location).update().version
    refresh(f.child) shouldBe "no_pending_deltas"
    MvCatalog.lookup(spark, TableIdentifier(f.child)).get.lastVersion shouldBe optimized
    assertMvCorrect(f.child, f.query)
  }

  it("refuses a redefined quiet wrapper, even with a projection marker, before any write") {
    val f = setup("qwf_redef", having = false)
    val original = spark.sessionState.catalog
      .getTableMetadata(TableIdentifier(f.parent))
      .viewText
      .getOrElse(fail("Expected a public view over the Top-K state"))
    sql(s"INSERT INTO ${f.quiet} VALUES (7)")
    def meta    = MvCatalog.lookup(spark, TableIdentifier(f.child)).get
    val before  = meta
    def cursors = CdfWatermarkCatalog.getAll(spark, f.child, before.sourceTables)
    val saved   = cursors
    val marker  = MvProjectionSource.CatalogProperty
    for (body <- Seq(s"SELECT * FROM ($original) w WHERE id > 1", original.replace("LIMIT 1", "LIMIT 2"))) {
      body should not be original
      for (marked <- Seq(false, true)) {
        spark.sql(s"ALTER VIEW ${f.parent} AS $body")
        if (marked) spark.sql(s"ALTER VIEW ${f.parent} SET TBLPROPERTIES ('$marker' = 'true')")
        intercept[IllegalArgumentException](refresh(f.child)).getMessage should include("whole Delta")
        meta shouldBe before
        cursors shouldBe saved
        mvDataVersion(f.child) shouldBe before.lastVersion
        spark.sql(s"ALTER VIEW ${f.parent} UNSET TBLPROPERTIES IF EXISTS ('$marker')")
      }
    }
    spark.sql(s"ALTER VIEW ${f.parent} AS $original")
    refresh(f.child) shouldBe "incremental_executed"
    assertMvCorrect(f.child, f.query)
  }
}
