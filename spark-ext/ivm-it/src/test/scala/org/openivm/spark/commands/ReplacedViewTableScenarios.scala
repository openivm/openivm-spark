package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view's own Delta table replaced outside OpenIVM, as CREATE OR REPLACE TABLE on its location does, is a table no
  * CREATE wrote (#547). Every refresh and policy switch refuses it with a typed error that names the recovery, and
  * changes nothing. DROP MATERIALIZED VIEW removes a view stored behind a backing table together with the table that
  * replaced it, whether the view was registered with a database or without one, so CREATE rebuilds it. A view that is
  * its own table keeps that table on DROP: it may now be another model's.
  */
abstract class ReplacedViewTableScenarios extends IvmParitySpecBase("replaced-view-table") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def aggregate(src: String): String  = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $src GROUP BY k"
  private def projection(src: String): String = s"SELECT k, v FROM $src WHERE v > 0"

  private def ident(view: String): TableIdentifier = spark.sessionState.sqlParser.parseTableIdentifier(view)

  private def meta(view: String): MvMetadata = MvCatalog.lookupStored(spark, ident(view)).get

  private def create(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') AS $query")

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a', 1), ('a', 2), ('b', 3)")
  }

  // CREATE OR REPLACE TABLE at the view's location from a copy of its rows: a new Delta table without OpenIVM's marker.
  private def replace(view: String, copy: String): String = {
    val location = meta(view).location
    spark.sql(s"CREATE TABLE $copy USING DELTA AS SELECT * FROM delta.`$location`").collect()
    spark.sql(s"CREATE OR REPLACE TABLE delta.`$location` USING DELTA AS SELECT * FROM $copy").collect()
    location
  }

  private def refused(statement: => Any): String = {
    val error = intercept[DeltaInputRefresh.UnprovenTarget](statement)
    error.reason shouldBe "target_identity_changed"
    error.getMessage should startWith("MATERIALIZED_VIEW_TARGET_UNPROVEN: Materialized view ")
    error.getMessage should include("was replaced outside OpenIVM. Nothing was modified.")
    error.getMessage
  }

  private def absent(location: String): Boolean = {
    val path = new Path(location)
    !path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  Seq("default.rvt_agg", "rvt_bare").foreach { view =>
    it(s"refuses $view once its backing table was replaced, and DROP and CREATE rebuild it") {
      val src = s"${view.stripPrefix("default.")}_src"
      source(src)
      create(view, aggregate(src))
      val location = replace(view, s"${src}_copy")
      sql(s"INSERT INTO $src VALUES ('c', 4)")
      val rows = spark.table(view).collect().toSet
      refused(sql(s"REFRESH MATERIALIZED VIEW $view")) should include(s"DROP MATERIALIZED VIEW ")
      refused(sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS"))
      refused(sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL"))
      spark.table(view).collect().toSet shouldBe rows
      sql(s"DROP MATERIALIZED VIEW $view")
      absent(location) shouldBe true
      spark.catalog.tableExists(view) shouldBe false
      spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
      create(view, aggregate(src))
      sql(s"INSERT INTO $src VALUES ('a', 5)")
      sql(s"REFRESH MATERIALIZED VIEW $view")
      assertMvCorrect(view, aggregate(src))
    }
  }

  it("refuses a projection once its table was replaced, and DROP keeps that table") {
    val view = "default.rvt_proj"
    val src  = "rvt_proj_src"
    source(src)
    create(view, projection(src))
    val location = replace(view, s"${src}_copy")
    sql(s"INSERT INTO $src VALUES ('c', 4)")
    refused(sql(s"REFRESH MATERIALIZED VIEW $view")) should include("releases the view and keeps that table")
    sql(s"DROP MATERIALIZED VIEW $view")
    MvCatalog.lookupStored(spark, ident(view)) shouldBe None
    spark.table(view).count() shouldBe 3L
    absent(location) shouldBe false
    sql(s"DROP TABLE $view")
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true) shouldBe true
    create(view, projection(src))
    sql(s"INSERT INTO $src VALUES ('d', 5)")
    sql(s"REFRESH MATERIALIZED VIEW $view")
    assertMvCorrect(view, projection(src))
  }
}

class ReplacedViewTableSpec    extends ReplacedViewTableScenarios with InterceptMode
class ReplacedViewTableCdfSpec extends ReplacedViewTableScenarios with CdfMode
