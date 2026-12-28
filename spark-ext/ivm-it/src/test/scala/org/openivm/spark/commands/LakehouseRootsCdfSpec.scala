package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, LakehouseRoots, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views whose schemas live in lakehouses, from an application that names none of OpenIVM's locations. */
class LakehouseRootsCdfSpec extends IvmParitySpecBase("lakehouse-roots") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def house(name: String): String = s"$warehouseDir/$name"

  private def path(location: String): String = new Path(location).toUri.getPath.stripSuffix("/")

  private def schema(db: String, lakehouse: String): Unit =
    sql(s"CREATE DATABASE $db LOCATION '${house(lakehouse)}/Tables/$db'")

  private def meta(view: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .getOrElse(fail(s"$view is not registered"))

  private val sumSql = "SELECT k, SUM(v) AS total FROM lhdef_a.lhdef_src GROUP BY k"

  override def beforeAll(): Unit = {
    super.beforeAll()
    schema("lhdef_a", "house_a")
    schema("lhdef_b", "house_b")
    sql("CREATE TABLE lhdef_a.lhdef_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhdef_a.lhdef_src VALUES (1, 10), (2, 20), (1, 5)")
    sql(s"CREATE MATERIALIZED VIEW lhdef_a.lhdef_sum AS $sumSql")
  }

  it("keeps a view in its lakehouse schema and the application's state in that lakehouse") {
    val lakehouse = house("house_a")
    path(meta("lhdef_a.lhdef_sum").location) should startWith(s"$lakehouse/Tables/lhdef_a/lhdef_sum")
    Seq(
      FeatureGate.stateSyncUri(spark),
      FeatureGate.streamingCheckpointArchiveUri(spark),
      FeatureGate.oneLakeTelemetryDir(spark),
      Some(LakehouseRoots.workRoot(spark))
    ).map(_.map(path)) shouldBe
      Seq("_openivm-state-sync", "_openivm-archive", "_openivm-telemetry", "_ivm-warehouse")
        .map(folder => Some(s"$lakehouse/Files/$folder"))
    new File(s"$lakehouse/Files/_openivm-state-sync").list() should not be empty
    sql("INSERT INTO lhdef_a.lhdef_src VALUES (3, 30), (2, 2)")
    refreshMv("lhdef_a.lhdef_sum")
    assertMvCorrect("lhdef_a.lhdef_sum", sumSql)
  }

  it("refuses a view in another lakehouse once the application keeps its state in one") {
    sql("CREATE TABLE lhdef_b.lhdef_other (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhdef_b.lhdef_other VALUES (1, 1)")
    val error = intercept[IllegalStateException] {
      sql(
        "CREATE MATERIALIZED VIEW lhdef_b.lhdef_other_sum AS SELECT k, SUM(v) AS total FROM lhdef_b.lhdef_other GROUP BY k"
      )
    }
    error.getMessage should include(path(house("house_b")))
    error.getMessage should include("Nothing was changed")
    spark.catalog.tableExists("lhdef_b.lhdef_other_sum") shouldBe false
    MvCatalog.lookup(spark, TableIdentifier("lhdef_other_sum", Some("lhdef_b"))) shouldBe None
    new File(s"${house("house_b")}/Tables/lhdef_b/lhdef_other_sum").exists() shouldBe false
    refreshMv("lhdef_a.lhdef_sum")
    assertMvCorrect("lhdef_a.lhdef_sum", sumSql)
  }

  it("keeps the mixed-case columns of a lakehouse view in the view's own table") {
    val query = "SELECT k AS KeyId, v AS AmountValue FROM lhdef_a.lhdef_src WHERE v > 1"
    sql(s"CREATE MATERIALIZED VIEW lhdef_a.lhdef_case AS $query")
    meta("lhdef_a.lhdef_case").usesBackingDataTable shouldBe false
    spark.table("lhdef_a.lhdef_case").columns.toSeq shouldBe Seq("KeyId", "AmountValue")
    sql("INSERT INTO lhdef_a.lhdef_src VALUES (4, 40)")
    refreshMv("lhdef_a.lhdef_case")
    assertMvCorrect("lhdef_a.lhdef_case", query)
  }

  it("derives no application location when the application names its state-sync location") {
    val named = s"$warehouseDir/named-state-sync"
    restartSpark(extraSparkConf + (FeatureGate.StateSyncUriKey -> named))
    try {
      Seq("lhdef_c" -> "house_c", "lhdef_d" -> "house_d").foreach { case (db, lakehouse) =>
        schema(db, lakehouse)
        sql(s"CREATE TABLE $db.lhdef_in (k INT, v BIGINT) USING DELTA")
        sql(s"INSERT INTO $db.lhdef_in VALUES (1, 1), (1, 2)")
        sql(s"CREATE MATERIALIZED VIEW $db.lhdef_out AS SELECT k, SUM(v) AS total FROM $db.lhdef_in GROUP BY k")
        path(meta(s"$db.lhdef_out").location) should startWith(s"${house(lakehouse)}/Tables/$db/lhdef_out")
      }
      FeatureGate.stateSyncUri(spark) shouldBe Some(named)
      FeatureGate.streamingCheckpointArchiveUri(spark) shouldBe None
      FeatureGate.oneLakeTelemetryDir(spark) shouldBe None
      LakehouseRoots.workRoot(spark) shouldBe spark.conf.get("spark.sql.warehouse.dir")
    } finally restartSpark(extraSparkConf)
  }
}
